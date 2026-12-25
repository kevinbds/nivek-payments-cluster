package outbox

import (
	"context"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/migrate"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/pgxx"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"github.com/kevinbds/nivek-payments-cluster/internal/service"
	"github.com/nats-io/nats.go"
)

func init() { service.Register("outbox-relay", run) }

// run is the outbox-relay service. Variables:
//
//	OUTBOX_BATCH      events per round and table (64)
//	OUTBOX_LEASE      how long a claimed event belongs to a replica (15s)
//	OUTBOX_RETENTION  how long a published event stays in the table (10m)
func run(ctx context.Context, _ []string) error {
	batch, err := platform.EnvInt("OUTBOX_BATCH", 64, 1, math.MaxInt)
	if err != nil {
		return err
	}
	lease, err := platform.EnvDuration("OUTBOX_LEASE", 15*time.Second, time.Second)
	if err != nil {
		return err
	}
	keep, err := platform.EnvDuration("OUTBOX_RETENTION", 10*time.Minute, 0)
	if err != nil {
		return err
	}
	pool, err := pgxx.Open(ctx, "outbox-relay")
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := migrate.Wait(ctx, pool); err != nil {
		return err
	}
	queue, err := natsx.Connect(ctx, "outbox-relay")
	if err != nil {
		return err
	}
	defer queue.Close()

	var wg sync.WaitGroup
	defer wg.Wait()
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	wakes, failed := map[string]chan struct{}{}, make(chan error, 2)
	for _, table := range []string{Payments, Ledger} {
		wake := make(chan struct{}, 1)
		wakes[table] = wake
		r := &Relay{Pool: pool, Queue: queue, Table: table, Owner: platform.PodName(), Lease: lease, Batch: batch, Wake: wake}
		wg.Go(func() {
			if err := r.Run(ctx); err != nil {
				failed <- err
				stop()
			}
		})
		wg.Go(func() { watch(ctx, r) })
	}
	if _, err := queue.NC.Subscribe(wakeSubject, func(m *nats.Msg) {
		select {
		case wakes[string(m.Data)] <- struct{}{}:
		default: // unknown table, or already told
		}
	}); err != nil {
		return err
	}
	janitor := &Janitor{Pool: pool, Keep: keep, Vacuum: []string{Payments, Ledger, "payments.payments", "ledger.accounts"}}
	wg.Go(func() { janitor.Run(ctx) })
	slog.Info("outbox-relay ready")
	err = service.ServeHTTP(ctx, platform.PortHTTP, nil, pgxx.Ready(pool))
	select {
	case gone := <-failed:
		return gone
	default:
		return err
	}
}

func watch(ctx context.Context, r *Relay) {
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	for {
		if err := r.observe(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("outbox lag unknown", "table", r.Table, "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
