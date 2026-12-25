package outbox

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const scope = "github.com/kevinbds/nivek-payments-cluster/internal/outbox"

var (
	tracer       = otel.Tracer(scope)
	meter        = otel.Meter(scope)
	published, _ = meter.Int64Counter("outbox.published", metric.WithDescription("Events confirmed by the broker, by table and outcome"))
	waiting, _   = meter.Int64Gauge("outbox.pending", metric.WithDescription("Events not published yet"))
	lag, _       = meter.Float64Gauge("outbox.lag", metric.WithUnit("s"), metric.WithDescription("Age of the oldest event not published yet"))
)

// Publisher stores a message and returns once the broker confirmed it. The
// same id published twice within the broker's window is stored once.
type Publisher interface {
	Publish(ctx context.Context, subject, id string, data []byte) error
}

// Relay moves events from the outbox tables to the queue. Any number of
// replicas may run.
//
// The usual way is one transaction that selects FOR UPDATE SKIP LOCKED,
// publishes and marks. It keeps the transaction open while waiting for the
// broker, which wastes a session on Linux and stops everybody in the browser,
// where a single session exists. So a round has three steps, and none of them
// holds a transaction across the network:
//
//  1. claim: one statement picks rows with SKIP LOCKED and writes a lease
//     (locked_by, locked_until);
//  2. publish, with a deadline shorter than the lease;
//  3. mark: one statement sets published_at.
//
// What can go wrong, and what covers it:
//
//   - The pod dies after 1. The lease expires and another replica takes over.
//   - The pod dies after 2. The event is published again with the same id: the
//     broker drops it inside its two minute window, and after that the
//     consumers do, because they are idempotent.
//   - Two replicas want events of the same payment. An event can only be
//     claimed when no older event of its aggregate is waiting, so the second
//     one leaves after the first was confirmed. The order of ids is the order
//     of commits here, because every writer locks the aggregate's row before
//     emitting.
//   - The queue is down or full. Rows stay in the table with a growing pause,
//     and the services keep accepting work.
type Relay struct {
	Pool  *pgxpool.Pool
	Queue Publisher
	Table string
	Owner string        // name of this replica, only informative
	Lease time.Duration // default 15s
	Batch int           // events per round, default 64
	Wake  <-chan struct{}
}

const (
	minPoll = 20 * time.Millisecond
	maxPoll = time.Second
	// gather is a pause after a round that was not full. Events that arrive
	// meanwhile share the next one, instead of paying two statements each.
	gather = 10 * time.Millisecond
	// publishTime is how long a batch waits for the broker. The client says
	// nothing when an answer gets lost with its connection, and the whole table
	// would wait for the end of the lease.
	publishTime = 5 * time.Second
)

// Run publishes until ctx ends. It returns an error when the broker answers
// but the stream is gone, or when the client closed its connection for good. A
// new Connect repairs both.
func (r *Relay) Run(ctx context.Context) error {
	idle, lost := minPoll, 0
	for ctx.Err() == nil {
		n, err := r.Round(ctx)
		if err != nil && ctx.Err() == nil {
			slog.Warn("outbox round failed", "table", r.Table, "err", err)
			idle = maxPoll
			if lost++; !errors.Is(err, jetstream.ErrNoStreamResponse) {
				lost = 0
			}
			if lost == 5 || errors.Is(err, nats.ErrConnectionClosed) {
				return fmt.Errorf("outbox %s: %w", r.Table, err)
			}
		}
		wait, wake := idle, r.Wake
		switch {
		case n >= r.batch():
			continue
		case n > 0: // publishing an event may have freed the next one of its aggregate
			idle, wait, wake = minPoll, gather, nil
		default:
			idle = min(idle*2, maxPoll)
		}
		select {
		case <-ctx.Done():
		case <-wake:
			idle = minPoll
		case <-time.After(wait):
		}
	}
	return nil
}

func (r *Relay) batch() int { return cmp.Or(r.Batch, 64) }

type row struct {
	id          int64
	eventID     string
	subject     string
	payload     []byte
	traceparent string
}

// Round does claim, publish and mark once. It returns how many events left;
// some may leave and others fail.
func (r *Relay) Round(ctx context.Context) (int, error) {
	lease := cmp.Or(r.Lease, 15*time.Second)
	// Counted from before the claim, so it always ends earlier than the lease in
	// the database: a replica that was frozen for a while, or whose connection to
	// Postgres died without a word, starts again instead of publishing late.
	leased, cancel := context.WithTimeout(ctx, lease)
	defer cancel()
	rows, err := r.claim(leased, lease, r.batch())
	if err != nil || len(rows) == 0 {
		return 0, err
	}
	sending, stop := context.WithTimeout(leased, publishTime)
	defer stop()

	// One batch never holds two events of one aggregate, so they can go
	// together.
	errs := make([]error, len(rows))
	var wg sync.WaitGroup
	for i, ev := range rows {
		wg.Go(func() {
			errs[i] = r.Queue.Publish(withTraceparent(sending, ev.traceparent), ev.subject, ev.eventID, ev.payload)
		})
	}
	wg.Wait()

	var sent, failed []int64
	var cause error
	for i, ev := range rows {
		if errs[i] == nil {
			sent = append(sent, ev.id)
		} else {
			failed, cause = append(failed, ev.id), errs[i]
		}
	}
	// A pod told to stop still records what the broker already confirmed.
	end, done := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer done()
	if err := r.mark(end, sent, failed); err != nil {
		return 0, errors.Join(fmt.Errorf("mark: %w", err), cause)
	}
	count(ctx, r.Table, len(sent), "ok")
	count(ctx, r.Table, len(failed), "error")
	if cause != nil {
		return len(sent), fmt.Errorf("%d of %d events not published: %w", len(failed), len(rows), cause)
	}
	return len(sent), nil
}

func (r *Relay) claim(ctx context.Context, lease time.Duration, batch int) ([]row, error) {
	found, err := r.Pool.Query(ctx, `
		with head as (
			select id from `+r.Table+` o
			where waiting
			  and (locked_until is null or locked_until < now())
			  and not exists (select from `+r.Table+` older
			                  where older.aggregate_id = o.aggregate_id and older.id < o.id and older.waiting)
			order by id limit $1
			for update skip locked)
		update `+r.Table+` o
		set locked_by = $2, locked_until = now() + $3 * interval '1 millisecond', attempts = attempts + 1
		from head where o.id = head.id
		returning o.id, o.event_id::text, o.subject, o.payload::text, coalesce(o.traceparent, '')`,
		batch, r.Owner, lease.Milliseconds())
	if err != nil {
		return nil, fmt.Errorf("claim: %w", err)
	}
	return pgx.CollectRows(found, func(c pgx.CollectableRow) (ev row, err error) {
		var payload string
		err = c.Scan(&ev.id, &ev.eventID, &ev.subject, &payload, &ev.traceparent)
		ev.payload = []byte(payload)
		return ev, err
	})
}

// mark does not check who holds the lease: whoever got the confirmation knows
// that the event is in the stream.
func (r *Relay) mark(ctx context.Context, sent, failed []int64) error {
	if len(sent) > 0 {
		if _, err := r.Pool.Exec(ctx, `update `+r.Table+` set published_at = now(), locked_by = null, locked_until = null where id = any($1)`, sent); err != nil {
			return err
		}
	}
	if len(failed) > 0 {
		if _, err := r.Pool.Exec(ctx, `update `+r.Table+` set locked_by = null, locked_until = now() + least(power(2, least(attempts, 5)), 30) * interval '100 milliseconds'
			where id = any($1) and waiting`, failed); err != nil {
			return err
		}
	}
	return nil
}

func count(ctx context.Context, table string, n int, outcome string) {
	if n > 0 {
		published.Add(ctx, int64(n), metric.WithAttributes(attribute.String("outbox.table", table), attribute.String("outcome", outcome)))
	}
}

// observe reports how far behind the queue is.
func (r *Relay) observe(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var n int64
	var age float64
	if err := r.Pool.QueryRow(ctx, `select count(*), coalesce(extract(epoch from now() - min(created_at)), 0)::float8
		from `+r.Table+` where waiting`).Scan(&n, &age); err != nil {
		return err
	}
	attrs := metric.WithAttributes(attribute.String("outbox.table", r.Table))
	waiting.Record(ctx, n, attrs)
	lag.Record(ctx, age, attrs)
	return nil
}
