package ledger

import (
	"context"
	"log/slog"
	"math"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/migrate"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/payments"
	"github.com/kevinbds/nivek-payments-cluster/internal/pgxx"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"github.com/kevinbds/nivek-payments-cluster/internal/service"
)

func init() { service.Register("ledger", run) }

// run is the ledger service. Variables:
//
//	LEDGER_STRATEGY         naive, atomic (default), optimistic, pessimistic or serializable
//	LEDGER_CONCURRENCY      messages in progress per pod (4)
//	LEDGER_ACK_WAIT         how long the queue waits before delivering again (10s)
//	LEDGER_FEE_POINTS       platform fee in hundredths of a percent (250)
//	LEDGER_OPENING_BALANCE  money in a new wallet, in minor units (1000000)
//	LAB_DISABLE_DEDUP       true posts a repeated message again
//	LAB_DISABLE_OUTBOX      true publishes after the commit instead of using the outbox
//	LAB_SHUFFLE_LOCKS       true locks accounts in random order
func run(ctx context.Context, _ []string) error {
	concurrency, err := platform.EnvInt("LEDGER_CONCURRENCY", 4, 1, math.MaxInt)
	if err != nil {
		return err
	}
	ackWait, err := platform.EnvDuration("LEDGER_ACK_WAIT", 10*time.Second, time.Second)
	if err != nil {
		return err
	}
	pool, err := pgxx.Open(ctx, "ledger")
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := migrate.Wait(ctx, pool); err != nil {
		return err
	}
	queue, err := natsx.Connect(ctx, "ledger")
	if err != nil {
		return err
	}
	defer queue.Close()
	l, err := New(pool, queue)
	if err != nil {
		return err
	}
	slog.Info("ledger ready", "strategy", l.name)
	return payments.Serve(ctx, func(ctx context.Context) error {
		return queue.Consume(ctx, natsx.Consumer{Stream: "PAYMENTS", Name: "ledger", Subjects: []string{payments.SubjectApproved},
			AckWait: ackWait, Concurrency: concurrency}, l.OnApproved)
	}, pgxx.Ready(pool))
}
