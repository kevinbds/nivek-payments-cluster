// Package payments holds what the API and the processor share: the payment,
// its state machine and the events about it. The services are in the
// subpackages api and processor.
package payments

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/kevinbds/nivek-payments-cluster/internal/outbox"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

const scope = "github.com/kevinbds/nivek-payments-cluster/internal/payments"

// Status is where a payment is in its life.
type Status string

const (
	Received Status = "received" // stored, waiting for the fraud model
	Scored   Status = "scored"   // the model answered
	Approved Status = "approved" // waiting for the ledger
	Declined Status = "declined" // refused by the model, final
	Settled  Status = "settled"  // money moved, final
	Failed   Status = "failed"   // approved, but the ledger refused, final
)

// next is the state machine. The trigger payments.check_status in the
// database repeats it.
var next = map[Status][]Status{
	Received: {Scored},
	Scored:   {Approved, Declined},
	Approved: {Settled, Failed},
}

// Statuses in the order a payment goes through them.
var Statuses = []Status{Received, Scored, Approved, Declined, Settled, Failed}

// CanBecome tells whether a payment may go from s to another status.
func (s Status) CanBecome(to Status) bool { return slices.Contains(next[s], to) }

// Final tells whether nothing else will happen to the payment.
func (s Status) Final() bool { return len(next[s]) == 0 }

// Request is what a client sends to create a payment.
type Request struct {
	MerchantID string `json:"merchant_id"`
	CustomerID string `json:"customer_id"`
	Amount     int64  `json:"amount"` // minor units: 1050 is 10.50
	Currency   string `json:"currency"`
	Method     string `json:"method"`
	Country    string `json:"country"`
	DeviceID   string `json:"device_id"`
}

// Payment is a payment as the API shows it.
type Payment struct {
	ID string `json:"id"`
	Request
	Status    Status    `json:"status"`
	Reason    string    `json:"reason,omitempty"`
	Score     *float64  `json:"score,omitempty"`
	Model     string    `json:"model,omitempty"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Columns and Scan read a Payment from payments.payments.
const Columns = `id::text, merchant_id, customer_id, amount, currency, method, country, device_id, status,
	coalesce(reason, ''), score, coalesce(model, ''), created_at, updated_at`

// Scan reads the columns above.
func Scan(row pgx.CollectableRow) (p Payment, err error) {
	err = row.Scan(&p.ID, &p.MerchantID, &p.CustomerID, &p.Amount, &p.Currency, &p.Method, &p.Country, &p.DeviceID, &p.Status,
		&p.Reason, &p.Score, &p.Model, &p.CreatedAt, &p.UpdatedAt)
	p.CreatedAt, p.UpdatedAt = p.CreatedAt.UTC(), p.UpdatedAt.UTC()
	return p, err
}

// ErrNotFound means that the payment does not exist, or not yet: with
// messages out of order both look the same, so the caller should retry.
var ErrNotFound = errors.New("payment not found")

// Lock reads a payment and keeps every other transaction away from it until
// this one ends. Whoever changes a payment or emits an event about it starts
// here, which is what puts the events of a payment in order.
func Lock(ctx context.Context, tx pgx.Tx, id string) (Payment, error) {
	rows, err := tx.Query(ctx, "select "+Columns+" from payments.payments where id = $1 for update", id)
	if err != nil {
		return Payment{}, err
	}
	p, err := pgx.CollectExactlyOneRow(rows, Scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return p, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	return p, err
}

// Move changes the status of a locked payment and writes its history, when
// the statements left for later run. UpdatedAt is known after that.
func Move(ctx context.Context, tx *outbox.Tx, p *Payment, to Status, reason string) error {
	if !p.Status.CanBecome(to) {
		return fmt.Errorf("payment %s is %s and cannot become %s", p.ID, p.Status, to)
	}
	tx.Later(`
		with moved as (
			update payments.payments set status = $2, reason = nullif($3, ''), score = $4, model = nullif($5, ''), updated_at = clock_timestamp()
			where id = $1 returning id, updated_at),
		noted as (
			insert into payments.transitions (payment_id, status, reason, trace_id, at)
			select id, $2, nullif($3, ''), nullif($6, ''), updated_at from moved)
		select updated_at from moved`, p.ID, string(to), reason, p.Score, p.Model, TraceID(ctx)).QueryRow(func(row pgx.Row) error { return row.Scan(&p.UpdatedAt) })
	p.Status, p.Reason = to, reason
	return nil
}

// TraceID of the current span, or "".
func TraceID(ctx context.Context) string {
	if sc := trace.SpanContextFromContext(ctx); sc.HasTraceID() {
		return sc.TraceID().String()
	}
	return ""
}

var transitions, _ = otel.Meter(scope).Int64Counter("payments.transitions", metric.WithDescription("Payments that reached each status"))

// Count adds to the metric of payments by status. Call it after the commit.
func Count(ctx context.Context, to Status, n int) {
	if n > 0 {
		transitions.Add(ctx, int64(n), metric.WithAttributes(attribute.String("payment.status", string(to))))
	}
}
