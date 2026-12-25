//go:build !js

package payments_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/ledger"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/payments"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// The tests in this file check what docs/concurrency.md says, over the whole
// path: requests over HTTP, a real queue, several pods.

// rush sends n payments of 1.00 from one wallet to one shop, eight at a time.
func (p *platform) rush(prefix string, n int) {
	p.Helper()
	var wg sync.WaitGroup
	for worker := range 8 {
		wg.Go(func() {
			for i := worker; i < n; i += 8 {
				p.pay(fmt.Sprint(prefix, i), "ana", "shop", 100)
			}
		})
	}
	wg.Wait()
	p.finished(n)
}

// retries reads the metric ledger.retries of this process.
func (p *platform) retries(strategy, reason string) (n int64) {
	p.Helper()
	var all metricdata.ResourceMetrics
	if err := metrics.Collect(p.Context(), &all); err != nil {
		p.Fatal(err)
	}
	for _, scope := range all.ScopeMetrics {
		for _, m := range scope.Metrics {
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok || m.Name != "ledger.retries" {
				continue
			}
			for _, d := range sum.DataPoints {
				s, _ := d.Attributes.Value(attribute.Key("ledger.strategy"))
				r, _ := d.Attributes.Value(attribute.Key("reason"))
				if s.AsString() == strategy && r.AsString() == reason {
					n += d.Value
				}
			}
		}
	}
	return n
}

func TestStrategiesWithSeveralSessions(t *testing.T) {
	for strategy, reason := range map[string]string{"naive": "", "atomic": "", "pessimistic": "", "optimistic": "stale_version", "serializable": "serialization_failure"} {
		t.Run(strategy, func(t *testing.T) {
			t.Setenv("LEDGER_STRATEGY", strategy)
			p := newPlatform(t)
			p.startAll(1, 1, 3)
			p.rush("k", 300)
			r := p.invariants()
			t.Logf("%+v, retries %d", r, p.retries(strategy, reason))
			if reason != "" && p.retries(strategy, reason) == 0 {
				t.Error("nobody lost a race, so this shows nothing")
			}
			if strategy != "naive" {
				if !r.OK {
					t.Fatal("something was lost")
				}
				return
			}
			if r.OK || r.Ledger[0].LostDebits == 0 || !slices.Contains(r.Violations, "lost_updates") || !slices.Contains(r.Violations, "balance_differs_from_entries") {
				t.Fatal("the damage does not show")
			}
			// The report counts exactly the debits the wallet did not feel.
			if balance := p.count("select balance from ledger.accounts where id = 'customer:ana:BRL'"); balance != 1_000_000-100*(300-r.Ledger[0].LostDebits) {
				t.Fatalf("the wallet has %d", balance)
			}
			// The entries are right, so the balances can be repaired.
			doc, err := os.ReadFile("../../docs/concurrency.md")
			if err != nil {
				t.Fatal(err)
			}
			_, repair, _ := strings.Cut(string(doc), "```sql\n")
			repair, _, _ = strings.Cut(repair, "```")
			if tag, err := p.pool.Exec(t.Context(), repair); err != nil || tag.RowsAffected() != 4 {
				t.Fatal(tag, err)
			}
			p.eventually("a repaired ledger", 10*time.Second, func() bool { return p.invariants().OK })
		})
	}
}

func TestShuffledLocksOnTheWholePath(t *testing.T) {
	t.Setenv("LAB_SHUFFLE_LOCKS", "true")
	p := newPlatform(t)
	// Postgres waits a second before it looks for a deadlock, and everybody
	// who needs those accounts waits too. The test has no time for that.
	for _, sql := range []string{"alter system set deadlock_timeout = '10ms'", "select pg_reload_conf()"} {
		if _, err := p.pool.Exec(t.Context(), sql); err != nil {
			t.Fatal(err)
		}
	}
	p.startAll(1, 1, 3)
	p.rush("k", 100)
	n := p.retries("atomic", "deadlock")
	t.Logf("%d deadlocks", n)
	if n == 0 {
		t.Error("no deadlock")
	}
	if r := p.invariants(); !r.OK {
		t.Fatalf("a deadlock must only cost time: %+v", r)
	}
}

// The ledger moves the money and cannot tell anybody. The message comes back,
// but by then the work looks done.
func TestDualWriteInTheLedger(t *testing.T) {
	for off, want := range map[string]payments.Status{"false": payments.Settled, "true": payments.Approved} {
		t.Run("off="+off, func(t *testing.T) {
			p := newPlatform(t)
			p.startAPI(p.queue())
			p.startScorer(p.queue())
			p.startRelay(p.queue())
			p.startProcessor(p.queue())
			t.Setenv("LAB_DISABLE_OUTBOX", off)
			broken := p.queue()
			broken.Close()
			l, err := ledger.New(p.open(), broken)
			if err != nil {
				t.Fatal(err)
			}
			acked := make(chan struct{})
			p.consumeApproved(p.queue(), func(ctx context.Context, m natsx.Message) error {
				err := l.OnApproved(ctx, m)
				if err == nil {
					close(acked)
				}
				return err
			})
			id := p.pay("k", "ana", "shop", 100)
			<-acked
			if n := p.count("select count(*) from ledger.transfers where payment_id = $1 and status = 'posted'", id); n != 1 {
				t.Fatalf("%d transfers", n)
			}
			if want == payments.Settled {
				p.finished(1)
				return
			}
			if s := p.statuses(); s[want] != 1 {
				t.Fatal(s)
			}
			if _, err := p.pool.Exec(t.Context(), "update payments.payments set updated_at = now() - interval '1 minute'"); err != nil {
				t.Fatal(err)
			}
			p.eventually("published events", 10*time.Second, func() bool { return p.count("select count(*) from payments.outbox where waiting") == 0 })
			// The message counts as waiting until the broker has the ack.
			p.eventually("a stuck payment", 10*time.Second, func() bool { return p.invariants().StuckPayments == 1 })
		})
	}
}

// The customer presses the button twice.
func TestRepeatedRequestsOnTheWholePath(t *testing.T) {
	for off, want := range map[string]int{"false": 20, "true": 40} {
		t.Run("off="+off, func(t *testing.T) {
			t.Setenv("LAB_DISABLE_IDEMPOTENCY", off)
			p := newPlatform(t)
			p.startAll(1, 1, 2)
			var wg sync.WaitGroup
			for i := range 20 {
				for range 2 {
					wg.Go(func() { p.pay(fmt.Sprint("k", i), "ana", "shop", 100) })
				}
			}
			wg.Wait()
			p.finished(want)
			if balance := p.count("select balance from ledger.accounts where id = 'customer:ana:BRL'"); balance != int64(1_000_000-100*want) {
				t.Fatalf("the wallet has %d after 20 purchases and %d payments", balance, want)
			}
			if r := p.invariants(); r.OK != (want == 20) || slices.Contains(r.Violations, "payment_created_twice") != (want == 40) {
				t.Fatalf("%+v", r)
			}
		})
	}
}

// The ledger commits and dies before the ack, so the queue delivers the
// message again.
func TestRepeatedDeliveriesOnTheWholePath(t *testing.T) {
	for off, times := range map[string]int64{"false": 1, "true": 2} {
		t.Run("off="+off, func(t *testing.T) {
			t.Setenv("LAB_DISABLE_DEDUP", off)
			p := newPlatform(t)
			p.startAPI(p.queue())
			p.startScorer(p.queue())
			p.startRelay(p.queue())
			p.startProcessor(p.queue())
			l, err := ledger.New(p.open(), p.queue())
			if err != nil {
				t.Fatal(err)
			}
			var again sync.WaitGroup
			const n = 20
			again.Add(n)
			p.consumeApproved(p.queue(), func(ctx context.Context, m natsx.Message) error {
				if err := l.OnApproved(ctx, m); err != nil {
					return err
				}
				if m.Attempt == 1 {
					return errors.New("no ack")
				}
				again.Done()
				return nil
			})
			p.rush("k", n)
			again.Wait()
			if posted := p.count("select count(*) from ledger.transfers where kind = 'payment'"); posted != n*times {
				t.Fatalf("%d transfers for %d payments", posted, n)
			}
			if balance := p.count("select balance from ledger.accounts where id = 'customer:ana:BRL'"); balance != 1_000_000-100*n*times {
				t.Fatalf("the wallet has %d", balance)
			}
			if r := p.invariants(); r.OK != (times == 1) || r.DoublePostings != n*(times-1) {
				t.Fatalf("%+v", r)
			}
			// Both postings tell the processor. The second is a repetition there.
			p.eventually("settled payments", 10*time.Second, func() bool { return p.statuses()[payments.Settled] == n })
		})
	}
}
