// Package outbox makes a database change and its event one single thing.
//
// Writing to Postgres and then to the queue are two steps, and a pod can die
// between them. So a service writes the event to a table in the same
// transaction as the change (this file) and the outbox-relay service publishes
// it later, as many times as needed (relay.go).
//
// LAB_DISABLE_OUTBOX=true goes back to the two steps, to see what is lost.
package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/pgxx"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"uuid"
)

// Tables the relay publishes. Every schema with events has one, with the
// same columns.
const (
	Payments = "payments.outbox"
	Ledger   = "ledger.outbox"
)

// wakeSubject carries a hint that a table has news. It is a plain message,
// outside any stream: losing it only costs the relay's polling interval.
const wakeSubject = "outbox.wake"

// Event is a message that leaves if, and only if, the transaction commits.
type Event struct {
	Aggregate string // events of the same aggregate are published in order
	Subject   string
	Body      any
	// Traceparent replaces the trace of the context when it is not empty.
	Traceparent string
}

// Box is one outbox table seen from the service that writes to it.
type Box struct {
	table string
	dual  bool
	queue atomic.Pointer[natsx.Client]
}

// NewBox returns the writer of one of the tables above.
func NewBox(table string) *Box {
	b := &Box{table: table, dual: platform.Env("LAB_DISABLE_OUTBOX", "false") == "true"}
	if b.dual {
		slog.Warn("lab: the outbox is off, events are published after the commit and a crash in between loses them")
	}
	return b
}

// Connect gives the box a queue connection. Without one everything still
// works, because the relay does the publishing: it just polls instead of
// being told. Only the lab's dual write really needs it.
func (b *Box) Connect(q *natsx.Client) { b.queue.Store(q) }

// Tx is a transaction that can also emit events, and that can leave
// statements for the end.
type Tx struct {
	pgx.Tx
	box     *Box
	later   pgx.Batch
	emitted int
	dual    []dualEvent
}

// Later queues a statement whose result is not needed to continue. Everything
// queued travels together right before the commit: one trip instead of one per
// statement. In the browser this is what decides the throughput, because
// while a transaction is open nobody else can use the only session.
//
// Use the returned value to check the result. An error there undoes the
// transaction.
func (t *Tx) Later(sql string, args ...any) *pgx.QueuedQuery { return t.later.Queue(sql, args...) }

// Flush runs the queued statements now, for whoever needs to read what they
// wrote.
func (t *Tx) Flush(ctx context.Context) (err error) {
	if t.later.Len() == 0 {
		return nil
	}
	batch := t.later
	t.later = pgx.Batch{}
	statements := make([]string, len(batch.QueuedQueries))
	for i, q := range batch.QueuedQueries {
		statements[i] = q.SQL
	}
	ctx, span := tracer.Start(ctx, "postgres batch", trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(
		attribute.String("db.system.name", "postgresql"), attribute.Int("db.operation.batch.size", len(statements)),
		attribute.String("db.query.text", strings.Join(statements, ";\n"))))
	defer span.End()
	if err = t.SendBatch(ctx, &batch).Close(); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	return err
}

type dualEvent struct {
	ctx  context.Context
	id   string
	ev   Event
	body []byte
}

// InTx runs f in a transaction, with the retries of pgxx.InTx.
func (b *Box) InTx(ctx context.Context, pool *pgxpool.Pool, opts pgx.TxOptions, f func(*Tx) error) error {
	return b.run(ctx, f, func(g func(pgx.Tx) error) error { return pgxx.InTx(ctx, pool, opts, g) })
}

// Once is InTx without retries, for callers that count and pace their own.
func (b *Box) Once(ctx context.Context, pool *pgxpool.Pool, opts pgx.TxOptions, f func(*Tx) error) error {
	return b.run(ctx, func(tx *Tx) error {
		// pgxx.InTx does this too: the triggers of cdc store it with each
		// change, and the trace goes on until the lake.
		if trace := Traceparent(ctx); trace != "" {
			tx.Later("select set_config('cluster.traceparent', $1, true)", trace)
		}
		return f(tx)
	}, func(g func(pgx.Tx) error) error { return pgx.BeginTxFunc(ctx, pool, opts, g) })
}

func (b *Box) run(ctx context.Context, f func(*Tx) error, begin func(func(pgx.Tx) error) error) error {
	var tx *Tx
	if err := begin(func(t pgx.Tx) error {
		tx = &Tx{Tx: t, box: b} // a retry starts with no events
		if err := f(tx); err != nil {
			return err
		}
		return tx.Flush(ctx)
	}); err != nil {
		return err
	}
	if b.dual {
		return b.publishNow(ctx, tx.dual)
	}
	if q := b.queue.Load(); q != nil && tx.emitted > 0 {
		_ = q.NC.Publish(wakeSubject, []byte(b.table))
	}
	return nil
}

// Emit adds events to the transaction. The error is only about encoding them.
func (t *Tx) Emit(ctx context.Context, events ...Event) error {
	if len(events) == 0 {
		return nil
	}
	n := len(events)
	aggregates, subjects, bodies, traces := make([]string, n), make([]string, n), make([]string, n), make([]*string, n)
	for i, ev := range events {
		body, err := json.Marshal(ev.Body)
		if err != nil {
			return fmt.Errorf("event %s: %w", ev.Subject, err)
		}
		if ev.Traceparent == "" {
			ev.Traceparent = Traceparent(ctx)
		}
		if t.box.dual {
			t.dual = append(t.dual, dualEvent{withTraceparent(ctx, ev.Traceparent), uuid.New().String(), ev, body})
			continue
		}
		aggregates[i], subjects[i], bodies[i] = ev.Aggregate, ev.Subject, string(body)
		if ev.Traceparent != "" {
			traces[i] = &ev.Traceparent
		}
	}
	if t.box.dual {
		return nil
	}
	t.emitted += n
	t.Later(`insert into `+t.box.table+` (aggregate_id, subject, payload, traceparent)
		select * from unnest($1::text[], $2::text[], $3::json[], $4::text[])`, aggregates, subjects, bodies, traces)
	return nil
}

// publishNow is the dual write. The change is already committed: when this
// fails, or the pod dies before it, nobody will ever send these events.
func (b *Box) publishNow(ctx context.Context, events []dualEvent) error {
	if len(events) == 0 {
		return nil
	}
	q := b.queue.Load()
	if q == nil {
		return errors.New("event lost: no connection to the queue")
	}
	for _, e := range events {
		ctx, cancel := context.WithTimeout(e.ctx, 2*time.Second)
		err := q.Publish(ctx, e.ev.Subject, e.id, e.body)
		cancel()
		if err != nil {
			return fmt.Errorf("event %s lost: %w", e.ev.Subject, err)
		}
	}
	return ctx.Err()
}

// Traceparent is the W3C header of the current span, or "" without one.
func Traceparent(ctx context.Context) string {
	c := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, c)
	return c.Get("traceparent")
}

func withTraceparent(ctx context.Context, traceparent string) context.Context {
	if traceparent == "" {
		return ctx
	}
	return otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier{"traceparent": traceparent})
}
