package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"mime"
	"net/http"
	"slices"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/kevinbds/nivek-payments-cluster/internal/outbox"
	"github.com/kevinbds/nivek-payments-cluster/internal/payments"
	"github.com/kevinbds/nivek-payments-cluster/internal/payments/httpjson"
)

const maxPaymentBody = 16 << 10

func (s *Server) createPayment(w http.ResponseWriter, r *http.Request) {
	if kind, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); kind != "application/json" {
		fail(w, r, http.StatusUnsupportedMediaType, "wrong-content-type", "Send application/json.")
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if !keyPattern.MatchString(key) {
		fail(w, r, http.StatusBadRequest, "idempotency-key", "Send an Idempotency-Key header with 1 to 200 visible characters, a new one for each payment.")
		return
	}
	var req payments.Request
	if !httpjson.Decode(w, r, maxPaymentBody, &req) {
		return
	}
	if errs := validate(req); errs != nil {
		fail(w, r, http.StatusBadRequest, "invalid-payment", "Some fields are not valid.", errs...)
		return
	}
	done, err := s.create(r.Context(), []order{{key: key, Request: req}})
	if err != nil {
		broken(w, r, err)
		return
	}
	if done[0].conflict {
		fail(w, r, http.StatusUnprocessableEntity, "idempotency-key-reused", "This Idempotency-Key already belongs to a payment with another body.")
		return
	}
	pay, line := done[0].payment, "payment received"
	if done[0].replayed {
		w.Header().Set("Idempotent-Replayed", "true")
		line = "repeated request, answered with the same payment"
	}
	payments.Log(r.Context(), line, "payment_id", pay.ID, "amount", pay.Amount, "currency", pay.Currency)
	w.Header().Set("Location", "/v1/payments/"+pay.ID)
	answer(w, http.StatusAccepted, pay)
}

// order is a request to create a payment, from any route.
type order struct {
	payments.Request
	key         string
	traceparent string // replaces the trace of the request when not empty
}

// hash identifies the content of an order, whatever its spacing was.
func (o order) hash() []byte {
	b, _ := json.Marshal(o.Request) // strings and an integer cannot fail
	sum := sha256.Sum256(b)
	return sum[:]
}

type outcome struct {
	payment  payments.Payment // as it was when created
	replayed bool             // the key already had this payment
	conflict bool             // the key belongs to a different order
}

// create stores the orders, their history and their events in one
// transaction. An order whose key exists returns the payment made before. Keys
// are never deleted: the money would move again when an old request, or an old
// import, is repeated.
//
// Two requests with the same key at the same time meet at the primary key of
// idempotency_keys: the second insert waits for the first transaction and
// then does nothing.
func (s *Server) create(ctx context.Context, orders []order) (done []outcome, err error) {
	ctx, end := payments.Span(ctx, "payments.create")
	defer func() { end(err) }()
	created := 0
	err = s.box.InTx(ctx, s.pool, pgx.TxOptions{}, func(tx *outbox.Tx) error {
		done, created = make([]outcome, len(orders)), 0
		ids := make([]string, len(orders))
		for i := range orders {
			ids[i] = uuid.NewV7().String()
		}
		fresh, now, err := s.reserve(ctx, tx, orders, ids)
		if err != nil {
			return err
		}
		if err := insert(ctx, tx, orders, ids, fresh, now); err != nil {
			return err
		}
		for i, o := range orders {
			if fresh[ids[i]] {
				created++
				done[i].payment = payments.Payment{ID: ids[i], Request: o.Request, Status: payments.Received, CreatedAt: now, UpdatedAt: now}
			}
		}
		if created == len(orders) {
			return nil
		}
		if err := tx.Flush(ctx); err != nil { // a key may repeat inside this very batch
			return err
		}
		if err := recall(ctx, tx, orders, done); err != nil {
			return err
		}
		if slices.ContainsFunc(done, func(d outcome) bool { return d.payment.ID == "" }) {
			return errors.New("an idempotency key has no payment")
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	payments.Count(ctx, payments.Received, created)
	return done, nil
}

// reserve takes the idempotency keys. It tells which payment ids got theirs,
// and the time of the transaction for them.
func (s *Server) reserve(ctx context.Context, tx pgx.Tx, orders []order, ids []string) (fresh map[string]bool, now time.Time, err error) {
	sql, args := "select id::text, now() from unnest($1::uuid[]) as t (id)", []any{ids}
	if s.idempotent {
		keys, hashes := make([]string, len(orders)), make([][]byte, len(orders))
		for i, o := range orders {
			keys[i], hashes[i] = o.key, o.hash()
		}
		// Sorted, so two batches that share keys wait instead of deadlocking.
		// Of two orders with the same key the first one gets it.
		sql = `insert into payments.idempotency_keys (key, request_hash, payment_id)
			select key, hash, id from unnest($1::text[], $2::bytea[], $3::uuid[]) with ordinality as t (key, hash, id, n) order by key, n
			on conflict do nothing returning payment_id::text, created_at`
		args = []any{keys, hashes, ids}
	}
	rows, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, now, err
	}
	fresh = make(map[string]bool, len(ids))
	var id string
	_, err = pgx.ForEachRow(rows, []any{&id, &now}, func() error { fresh[id] = true; return nil })
	return fresh, now.UTC(), err
}

func insert(ctx context.Context, tx *outbox.Tx, orders []order, ids []string, fresh map[string]bool, now time.Time) error {
	var c struct {
		ids, merchants, customers, currencies, methods, countries, devices, keys []string
		amounts                                                                  []int64
	}
	var events []outbox.Event
	for i, o := range orders {
		if !fresh[ids[i]] {
			continue
		}
		c.ids, c.keys = append(c.ids, ids[i]), append(c.keys, o.key)
		c.merchants, c.customers, c.devices = append(c.merchants, o.MerchantID), append(c.customers, o.CustomerID), append(c.devices, o.DeviceID)
		c.currencies, c.methods, c.countries = append(c.currencies, o.Currency), append(c.methods, o.Method), append(c.countries, o.Country)
		c.amounts = append(c.amounts, o.Amount)
		events = append(events, outbox.Event{Aggregate: ids[i], Subject: payments.SubjectRequested, Traceparent: o.traceparent,
			Body: payments.RequestedEvent{PaymentID: ids[i], Request: o.Request, CreatedAt: now}})
	}
	if len(c.ids) == 0 {
		return nil
	}
	tx.Later(`insert into payments.payments
		(id, merchant_id, customer_id, amount, currency, method, country, device_id, idempotency_key, created_at, updated_at)
		select *, $10::timestamptz, $10::timestamptz
		from unnest($1::uuid[], $2::text[], $3::text[], $4::bigint[], $5::text[], $6::text[], $7::text[], $8::text[], $9::text[])`,
		c.ids, c.merchants, c.customers, c.amounts, c.currencies, c.methods, c.countries, c.devices, c.keys, now)
	tx.Later(`insert into payments.transitions (payment_id, status, trace_id, at)
		select id, $2, nullif($3, ''), $4 from unnest($1::uuid[]) as t (id)`, c.ids, string(payments.Received), payments.TraceID(ctx), now)
	return tx.Emit(ctx, events...)
}

// recall fills the outcomes of the keys that were taken before. The answer is
// the one the first request got, even if the payment is settled by now.
func recall(ctx context.Context, tx pgx.Tx, orders []order, done []outcome) error {
	missing := map[string][]int{}
	var keys []string
	for i, d := range done {
		if d.payment.ID == "" {
			missing[orders[i].key] = append(missing[orders[i].key], i)
			keys = append(keys, orders[i].key)
		}
	}
	rows, err := tx.Query(ctx, `select k.key, k.request_hash, p.id::text, p.merchant_id, p.customer_id, p.amount, p.currency, p.method, p.country, p.device_id, p.created_at
		from payments.idempotency_keys k join payments.payments p on p.id = k.payment_id where k.key = any($1)`, keys)
	if err != nil {
		return err
	}
	var key string
	var hash []byte
	p := payments.Payment{Status: payments.Received}
	_, err = pgx.ForEachRow(rows, []any{&key, &hash, &p.ID, &p.MerchantID, &p.CustomerID, &p.Amount, &p.Currency, &p.Method, &p.Country, &p.DeviceID, &p.CreatedAt}, func() error {
		p.CreatedAt = p.CreatedAt.UTC()
		p.UpdatedAt = p.CreatedAt
		for _, i := range missing[key] {
			same := bytes.Equal(hash, orders[i].hash())
			done[i] = outcome{payment: p, replayed: same, conflict: !same}
		}
		return nil
	})
	return err
}
