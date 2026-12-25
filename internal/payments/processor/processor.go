// Package processor is the processor service: it moves payments through the
// state machine when the fraud model and the ledger answer.
//
// Messages arrive at least once and in any order. The rule for every one of
// them is the same, under a lock on the payment:
//
//   - the payment is where the message expects it: do the move;
//   - the payment already went past that point: a repetition, ignore it;
//   - the payment is not there yet: fail, and the queue delivers it again;
//   - the message contradicts what happened (a settled payment that the
//     ledger now rejects): dead letter, a person has to look.
package processor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"sync"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kevinbds/nivek-payments-cluster/internal/migrate"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/outbox"
	"github.com/kevinbds/nivek-payments-cluster/internal/payments"
	"github.com/kevinbds/nivek-payments-cluster/internal/pgxx"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"github.com/kevinbds/nivek-payments-cluster/internal/service"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

func init() { service.Register("processor", run) }

var settling, _ = otel.Meter("github.com/kevinbds/nivek-payments-cluster/internal/payments/processor").Float64Histogram("payments.settlement.duration",
	metric.WithUnit("s"), metric.WithDescription("Time from received to a final status"),
	metric.WithExplicitBucketBoundaries(.05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 300))

// run is the service. PROCESSOR_CONCURRENCY (4) is how many messages of each
// kind a pod handles at once.
func run(ctx context.Context, _ []string) error {
	concurrency, err := platform.EnvInt("PROCESSOR_CONCURRENCY", 4, 1, math.MaxInt)
	if err != nil {
		return err
	}
	pool, err := pgxx.Open(ctx, "processor")
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := migrate.Wait(ctx, pool); err != nil {
		return err
	}
	queue, err := natsx.Connect(ctx, "processor")
	if err != nil {
		return err
	}
	defer queue.Close()
	p := New(pool, queue)
	slog.Info("processor ready")
	return payments.Serve(ctx, func(ctx context.Context) error { return p.Consume(ctx, queue, concurrency) }, pgxx.Ready(pool))
}

// Processor handles the messages.
type Processor struct {
	pool *pgxpool.Pool
	box  *outbox.Box
}

// New returns a processor that keeps its state in pool.
func New(pool *pgxpool.Pool, queue *natsx.Client) *Processor {
	box := outbox.NewBox(outbox.Payments)
	box.Connect(queue)
	return &Processor{pool: pool, box: box}
}

// Consume handles messages until ctx ends or one of the consumers fails.
func (p *Processor) Consume(ctx context.Context, queue *natsx.Client, concurrency int) error {
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	consumers := []struct {
		spec   natsx.Consumer
		handle natsx.Handler
	}{
		{natsx.Consumer{Stream: "SCORES", Name: "processor", Subjects: []string{payments.SubjectScored}, Concurrency: concurrency}, p.OnScored},
		{natsx.Consumer{Stream: "LEDGER", Name: "processor-ledger", Subjects: []string{payments.SubjectLedgerPosted, payments.SubjectLedgerRejected}, Concurrency: concurrency}, p.OnLedger},
	}
	errs := make([]error, len(consumers))
	var wg sync.WaitGroup
	for i, c := range consumers {
		wg.Go(func() {
			defer stop()
			if err := queue.Consume(ctx, c.spec, c.handle); err != nil && ctx.Err() == nil {
				errs[i] = fmt.Errorf("consumer %s: %w", c.spec.Name, err)
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// OnScored handles payments.scored: the decision of the fraud model.
func (p *Processor) OnScored(ctx context.Context, m natsx.Message) error {
	var ev payments.ScoredEvent
	if err := json.Unmarshal(m.Data, &ev); err != nil {
		return natsx.Permanent(err)
	}
	if _, err := uuid.Parse(ev.PaymentID); err != nil {
		return natsx.Permanent(fmt.Errorf("payment_id %q: %w", ev.PaymentID, err))
	}
	if ev.Score < 0 || ev.Score > 1 {
		return natsx.Permanent(fmt.Errorf("score %v is not between 0 and 1", ev.Score))
	}
	to, subject := payments.Approved, payments.SubjectApproved
	switch ev.Decision {
	case "approve":
	case "decline":
		to, subject = payments.Declined, payments.SubjectDeclined
	default:
		return natsx.Permanent(fmt.Errorf("unknown decision %q", ev.Decision))
	}
	return p.change(ctx, ev.PaymentID, func(tx *outbox.Tx, pay *payments.Payment) error {
		if pay.Status != payments.Received {
			return errRepeated // the first decision stands
		}
		pay.Score, pay.Model = &ev.Score, ev.Model
		if err := payments.Move(ctx, tx, pay, payments.Scored, ""); err != nil {
			return err
		}
		if err := payments.Move(ctx, tx, pay, to, strings.Join(ev.Reasons, ", ")); err != nil {
			return err
		}
		return tx.Emit(ctx, outbox.Event{Aggregate: pay.ID, Subject: subject, Body: payments.Decided(*pay)})
	}, payments.Scored, to)
}

// OnLedger handles ledger.posted and ledger.rejected.
func (p *Processor) OnLedger(ctx context.Context, m natsx.Message) error {
	var ev payments.LedgerEvent
	if err := json.Unmarshal(m.Data, &ev); err != nil {
		return natsx.Permanent(err)
	}
	if _, err := uuid.Parse(ev.PaymentID); err != nil {
		return natsx.Permanent(fmt.Errorf("payment_id %q: %w", ev.PaymentID, err))
	}
	to, subject := payments.Settled, payments.SubjectSettled
	switch ev.Status {
	case "posted":
	case "rejected":
		to, subject = payments.Failed, payments.SubjectFailed
	default:
		return natsx.Permanent(fmt.Errorf("unknown ledger status %q", ev.Status))
	}
	return p.change(ctx, ev.PaymentID, func(tx *outbox.Tx, pay *payments.Payment) error {
		switch {
		case pay.Status == to:
			return errRepeated
		case pay.Status.Final():
			return natsx.Permanent(fmt.Errorf("the ledger says %s, but payment %s is %s", ev.Status, pay.ID, pay.Status))
		case pay.Status != payments.Approved:
			return fmt.Errorf("the ledger says %s, but payment %s is still %s", ev.Status, pay.ID, pay.Status)
		}
		if err := payments.Move(ctx, tx, pay, to, ev.Reason); err != nil {
			return err
		}
		return tx.Emit(ctx, outbox.Event{Aggregate: pay.ID, Subject: subject, Body: payments.Decided(*pay)})
	}, to)
}

// errRepeated rolls back a transaction that had nothing to do.
const errRepeated = pgxx.Outcome("already done")

// change locks a payment and runs f on it. reached are the statuses to count
// when it commits.
func (p *Processor) change(ctx context.Context, id string, f func(*outbox.Tx, *payments.Payment) error, reached ...payments.Status) (err error) {
	ctx, end := payments.Span(ctx, "payment.change", attribute.String("payment.id", id))
	defer func() { end(err) }()
	var pay payments.Payment
	err = p.box.InTx(ctx, p.pool, pgx.TxOptions{}, func(tx *outbox.Tx) error {
		var err error
		if pay, err = payments.Lock(ctx, tx, id); err != nil {
			return err
		}
		return f(tx, &pay)
	})
	if err == errRepeated {
		return nil
	}
	if err != nil {
		return err
	}
	for _, s := range reached {
		payments.Count(ctx, s, 1)
	}
	if pay.Status.Final() {
		took := pay.UpdatedAt.Sub(pay.CreatedAt).Seconds()
		settling.Record(ctx, took, metric.WithAttributes(attribute.String("payment.status", string(pay.Status))))
		payments.Log(ctx, "payment "+string(pay.Status), "payment_id", pay.ID, "amount", pay.Amount, "currency", pay.Currency, "seconds", took)
	}
	return nil
}
