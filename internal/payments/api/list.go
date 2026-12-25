package api

import (
	"net/http"
	"slices"
	"strconv"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/kevinbds/nivek-payments-cluster/internal/payments"
)

// page is what every list accepts: ?limit= and ?cursor=. The cursor is the
// key of the last row seen, so a page costs the same at any depth and rows
// that arrive meanwhile never shift it.
type page struct {
	limit  int
	cursor string
}

func readPage(w http.ResponseWriter, r *http.Request) (page, bool) {
	p := page{limit: 50, cursor: r.URL.Query().Get("cursor")}
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 200 {
			fail(w, r, http.StatusBadRequest, "bad-query", "The limit must be a number from 1 to 200.")
			return p, false
		}
		p.limit = n
	}
	return p, true
}

// cut removes the extra row that a query fetched to know whether there is
// another page.
func cut[T any](rows []T, limit int) ([]T, bool) {
	if len(rows) <= limit {
		return rows, false
	}
	return rows[:limit], true
}

func (s *Server) listPayments(w http.ResponseWriter, r *http.Request) {
	p, ok := readPage(w, r)
	if !ok {
		return
	}
	status := r.URL.Query().Get("status")
	if status != "" && !slices.Contains(payments.Statuses, payments.Status(status)) {
		fail(w, r, http.StatusBadRequest, "bad-query", "There is no such status.")
		return
	}
	cursor := uuid.Max().String()
	if p.cursor != "" {
		id, err := uuid.Parse(p.cursor)
		if err != nil {
			fail(w, r, http.StatusBadRequest, "bad-query", "The cursor is not valid.")
			return
		}
		cursor = id.String()
	}
	// The statement is planned with the values, so an empty filter costs
	// nothing and the others use their index.
	rows, err := s.pool.Query(r.Context(), "select "+payments.Columns+` from payments.payments
		where id < $1 and ($2::text = '' or status = $2) and ($3::text = '' or merchant_id = $3) and ($4::text = '' or customer_id = $4)
		order by id desc limit $5`, cursor, status, r.URL.Query().Get("merchant_id"), r.URL.Query().Get("customer_id"), p.limit+1)
	if err != nil {
		broken(w, r, err)
		return
	}
	found, err := pgx.CollectRows(rows, payments.Scan)
	if err != nil {
		broken(w, r, err)
		return
	}
	found, more := cut(found, p.limit)
	next := ""
	if more {
		next = found[len(found)-1].ID
	}
	answer(w, http.StatusOK, map[string]any{"payments": found, "next_cursor": next})
}

type step struct {
	Status  payments.Status `json:"status"`
	Reason  string          `json:"reason,omitempty"`
	TraceID string          `json:"trace_id,omitempty"`
	At      time.Time       `json:"at"`
}

func (s *Server) getPayment(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		fail(w, r, http.StatusNotFound, "not-found", "There is no payment with this id.")
		return
	}
	// One statement, so the status and the history come from the same moment.
	rows, err := s.pool.Query(r.Context(), "select p.*, t.status, coalesce(t.reason, ''), coalesce(t.trace_id, ''), t.at from (select "+payments.Columns+`
		from payments.payments where id = $1) p join payments.transitions t on t.payment_id = $1 order by t.id`, id.String())
	if err != nil {
		broken(w, r, err)
		return
	}
	var p payments.Payment
	var t step
	history := []step{}
	_, err = pgx.ForEachRow(rows, []any{&p.ID, &p.MerchantID, &p.CustomerID, &p.Amount, &p.Currency, &p.Method, &p.Country, &p.DeviceID, &p.Status,
		&p.Reason, &p.Score, &p.Model, &p.CreatedAt, &p.UpdatedAt, &t.Status, &t.Reason, &t.TraceID, &t.At}, func() error {
		t.At = t.At.UTC()
		history = append(history, t)
		return nil
	})
	if err != nil {
		broken(w, r, err)
		return
	}
	if len(history) == 0 {
		fail(w, r, http.StatusNotFound, "not-found", "There is no payment with this id.")
		return
	}
	p.CreatedAt, p.UpdatedAt = p.CreatedAt.UTC(), p.UpdatedAt.UTC()
	answer(w, http.StatusOK, struct {
		payments.Payment
		History []step `json:"history"`
	}{p, history})
}

var accountKinds = []string{"customer", "merchant", "fees", "cash"}

type account struct {
	ID        string    `json:"id"`
	Kind      string    `json:"kind"`
	Owner     string    `json:"owner"`
	Currency  string    `json:"currency"`
	Balance   int64     `json:"balance"`
	Version   int64     `json:"version"`
	UpdatedAt time.Time `json:"updated_at"`
}

func (s *Server) listAccounts(w http.ResponseWriter, r *http.Request) {
	p, ok := readPage(w, r)
	if !ok {
		return
	}
	kind := r.URL.Query().Get("kind")
	if kind != "" && !slices.Contains(accountKinds, kind) {
		fail(w, r, http.StatusBadRequest, "bad-query", "There is no such kind.")
		return
	}
	rows, err := s.pool.Query(r.Context(), `select id, kind, owner, currency, balance, version, updated_at from ledger.accounts
		where id > $1 and ($2::text = '' or kind = $2) order by id limit $3`, p.cursor, kind, p.limit+1)
	if err != nil {
		broken(w, r, err)
		return
	}
	found, err := pgx.CollectRows(rows, pgx.RowToStructByPos[account])
	if err != nil {
		broken(w, r, err)
		return
	}
	found, more := cut(found, p.limit)
	next := ""
	if more {
		next = found[len(found)-1].ID
	}
	answer(w, http.StatusOK, map[string]any{"accounts": found, "next_cursor": next})
}
