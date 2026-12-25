//go:build !js

package ledger

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kevinbds/nivek-payments-cluster/db"
	"github.com/kevinbds/nivek-payments-cluster/internal/migrate"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/payments"
	"github.com/kevinbds/nivek-payments-cluster/internal/pgxx"
	"github.com/kevinbds/nivek-payments-cluster/internal/testkit"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// reader sees the metrics of every test in this package. The global meter
// provider can be set only once.
var reader = sdkmetric.NewManualReader()

// spans has the traces that a test starts itself.
var spans = tracetest.NewSpanRecorder()

func TestMain(m *testing.M) {
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans), sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.NeverSample()))))
	m.Run()
}

func retriesSoFar(t *testing.T, strategy, reason string) (n int64) {
	t.Helper()
	var all metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &all); err != nil {
		t.Fatal(err)
	}
	for _, scope := range all.ScopeMetrics {
		for _, m := range scope.Metrics {
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok || m.Name != "ledger.retries" {
				continue
			}
			for _, p := range sum.DataPoints {
				s, _ := p.Attributes.Value("ledger.strategy")
				r, _ := p.Attributes.Value("reason")
				if s.AsString() == strategy && r.AsString() == reason {
					n += p.Value
				}
			}
		}
	}
	return n
}

func open(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxx.Open(t.Context(), "test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func migrated(t *testing.T) *pgxpool.Pool {
	t.Helper()
	testkit.Postgres(t)
	pool := open(t)
	if _, err := migrate.Up(t.Context(), pool, db.Migrations); err != nil {
		t.Fatal(err)
	}
	return pool
}

// replicas are ledgers with a pool each, like pods.
func replicas(t *testing.T, n int) []*Ledger {
	t.Helper()
	all := make([]*Ledger, n)
	for i := range all {
		l, err := New(open(t), nil)
		if err != nil {
			t.Fatal(err)
		}
		all[i] = l
	}
	return all
}

func approved(customer, merchant string, amount int64) natsx.Message {
	b, _ := json.Marshal(payments.DecidedEvent{PaymentID: uuid.New().String(), CustomerID: customer, MerchantID: merchant,
		Amount: amount, Currency: "BRL", Status: payments.Approved})
	return natsx.Message{Subject: payments.SubjectApproved, Data: b}
}

// deliver gives the messages to the replicas, four at a time in each one.
func deliver(t *testing.T, ledgers []*Ledger, messages []natsx.Message) {
	t.Helper()
	queue := make(chan natsx.Message, len(messages))
	for _, m := range messages {
		queue <- m
	}
	close(queue)
	var wg sync.WaitGroup
	for _, l := range ledgers {
		for range 4 {
			wg.Go(func() {
				for m := range queue {
					err := l.OnApproved(t.Context(), m)
					for again := 0; err != nil && again < 4; again++ { // the queue does the same
						err = l.OnApproved(t.Context(), m)
					}
					if err != nil {
						t.Error(err)
					}
				}
			})
		}
	}
	wg.Wait()
}

type balance struct{ balance, version, entries, sum int64 }

func balanceOf(t *testing.T, pool *pgxpool.Pool, id string) (b balance) {
	t.Helper()
	err := pool.QueryRow(t.Context(), `select a.balance, a.version, count(e.id), coalesce(sum(e.amount), 0)::bigint
		from ledger.accounts a left join ledger.entries e on e.account_id = a.id where a.id = $1 group by a.id`, id).Scan(&b.balance, &b.version, &b.entries, &b.sum)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func count1(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) (n int64) {
	t.Helper()
	if err := pool.QueryRow(t.Context(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// Three replicas debit the same wallet 300 times.
func TestStrategiesOnOneAccount(t *testing.T) {
	pool := migrated(t)
	for name := range strategies {
		t.Run(name, func(t *testing.T) {
			t.Setenv("LEDGER_STRATEGY", name)
			ledgers := replicas(t, 3)
			messages := make([]natsx.Message, 300)
			for i := range messages {
				messages[i] = approved("same-"+name, "shop-"+name, 100)
			}
			deliver(t, ledgers, messages)

			wallet := balanceOf(t, pool, "customer:same-"+name+":BRL")
			shop := balanceOf(t, pool, "merchant:shop-"+name+":BRL")
			t.Logf("wallet %+v, shop %+v", wallet, shop)
			// The entries never lie, whatever the strategy.
			if wallet.entries != 301 || wallet.sum != 1_000_000-300*100 || shop.sum != 300*98 {
				t.Fatalf("entries: wallet %+v, shop %+v", wallet, shop)
			}
			lost := wallet.entries - wallet.version
			if name == "naive" {
				if lost == 0 || wallet.balance == wallet.sum {
					t.Fatalf("naive lost nothing: %+v", wallet)
				}
				// Every lost debit is worth 100, so the count and the money
				// must tell the same story.
				if wallet.balance-wallet.sum != lost*100 {
					t.Fatalf("%d debits lost, but the balance is off by %d", lost, wallet.balance-wallet.sum)
				}
				return
			}
			for _, b := range []balance{wallet, shop} {
				if b.balance != b.sum || b.version != b.entries {
					t.Fatalf("lost updates: %+v", b)
				}
			}
			reason := map[string]string{"optimistic": "stale_version", "serializable": "serialization_failure"}[name]
			if reason != "" && retriesSoFar(t, name, reason) == 0 {
				t.Fatalf("%s never retried, so this test did not create any contention", name)
			}
		})
	}
	// Entries of all transfers together, and of each one, add up to zero.
	if n := count1(t, pool, "select coalesce(sum(amount), 0)::bigint from ledger.entries"); n != 0 {
		t.Fatal("entries add up to", n)
	}
}

// Thirty payments race for a wallet that can pay ten.
func TestWalletNeverGoesBelowZero(t *testing.T) {
	pool := migrated(t)
	t.Setenv("LEDGER_OPENING_BALANCE", "1000")
	for name := range strategies {
		if name == "naive" {
			continue
		}
		t.Run(name, func(t *testing.T) {
			t.Setenv("LEDGER_STRATEGY", name)
			messages := make([]natsx.Message, 30)
			for i := range messages {
				messages[i] = approved("poor-"+name, "shop", 100)
			}
			deliver(t, replicas(t, 3), messages)
			wallet := balanceOf(t, pool, "customer:poor-"+name+":BRL")
			if wallet.balance != 0 || wallet.sum != 0 || wallet.entries != 11 {
				t.Fatalf("%+v", wallet)
			}
		})
	}
	n := int64(len(strategies) - 1)
	if posted := count1(t, pool, "select count(*) from ledger.transfers where kind = 'payment' and status = 'posted'"); posted != 10*n {
		t.Fatalf("%d transfers posted, want %d", posted, 10*n)
	}
	if rejected := count1(t, pool, "select count(*) from ledger.outbox where subject = 'ledger.rejected'"); rejected != 20*n {
		t.Fatalf("%d rejections announced, want %d", rejected, 20*n)
	}
}

func TestSameMessageManyTimes(t *testing.T) {
	pool := migrated(t)
	m := approved("ana", "shop", 1000)
	repeated := []natsx.Message{m, m, m, m, m, m, m, m}

	deliver(t, replicas(t, 2), repeated)
	if w := balanceOf(t, pool, "customer:ana:BRL"); w.balance != 1_000_000-1000 || w.entries != 2 {
		t.Fatalf("a repeated message moved money again: %+v", w)
	}
	if n := count1(t, pool, "select count(*) from ledger.outbox"); n != 1 {
		t.Fatalf("%d events for one transfer", n)
	}

	// Without the protection the same messages do the damage.
	t.Setenv("LAB_DISABLE_DEDUP", "true")
	deliver(t, replicas(t, 2), repeated)
	if w := balanceOf(t, pool, "customer:ana:BRL"); w.balance != 1_000_000-9*1000 {
		t.Fatalf("LAB_DISABLE_DEDUP protected the wallet: %+v", w)
	}
}

// A queue delivers more than once and a wallet can be empty. A graph that shows
// these as failures of the ledger hides the real ones.
func TestExpectedOutcomesAreNoFailures(t *testing.T) {
	spans.Reset()
	pool := migrated(t)
	ledger := replicas(t, 1)[0]
	ctx := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{1}, TraceFlags: trace.FlagsSampled}))
	failed := func() (names []string) {
		for _, s := range spans.Ended() {
			if s.Status().Code == codes.Error {
				names = append(names, s.Name())
			}
		}
		return names
	}
	paid, refused := approved("ana", "shop", 1000), approved("ana", "shop", 1<<40)
	for _, m := range []natsx.Message{paid, paid, refused, refused} {
		if err := ledger.OnApproved(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	if len(spans.Ended()) == 0 || len(failed()) > 0 {
		t.Fatalf("%d spans, failed: %q", len(spans.Ended()), failed())
	}
	if _, err := pool.Exec(ctx, "drop table ledger.entries"); err != nil {
		t.Fatal(err)
	}
	if err := ledger.OnApproved(ctx, approved("ana", "shop", 1)); err == nil || !slices.Contains(failed(), "postgres batch") {
		t.Fatalf("%v, failed: %q", err, failed())
	}
}

// Locking in random order deadlocks. Postgres aborts one of the two, the
// ledger tries again, and the balances are still right.
func TestShuffledLocksDeadlockAndRecover(t *testing.T) {
	pool := migrated(t)
	// The default waits a second before looking for deadlocks.
	if _, err := pool.Exec(t.Context(), "alter system set deadlock_timeout = '10ms'"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), "select pg_reload_conf()"); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LEDGER_STRATEGY", "pessimistic")
	messages := func(who string) []natsx.Message {
		all := make([]natsx.Message, 100)
		for i := range all {
			all[i] = approved(who, "shop-"+who, 100)
		}
		return all
	}
	deliver(t, replicas(t, 3), messages("sorted"))
	if n := retriesSoFar(t, "pessimistic", "deadlock"); n != 0 {
		t.Fatalf("%d deadlocks with sorted locks", n)
	}
	t.Setenv("LAB_SHUFFLE_LOCKS", "true")
	deliver(t, replicas(t, 3), messages("shuffled"))
	n := retriesSoFar(t, "pessimistic", "deadlock")
	t.Logf("%d deadlocks", n)
	if n == 0 {
		t.Fatal("shuffled locks never deadlocked")
	}
	if w := balanceOf(t, pool, "customer:shuffled:BRL"); w.balance != 1_000_000-100*100 || w.version != w.entries {
		t.Fatalf("%+v", w)
	}
}

func TestDatabaseRefusesBadBookkeeping(t *testing.T) {
	pool := migrated(t)
	deliver(t, replicas(t, 1), []natsx.Message{approved("ana", "shop", 1000)})
	const transfer = "insert into ledger.transfers (id, dedup_key, kind, status, currency) values ('00000000-0000-0000-0000-00000000000%d', 'k%d', 'payment', '%s', '%s');"
	const entry = "insert into ledger.entries (transfer_id, account_id, amount) values ('00000000-0000-0000-0000-00000000000%d', '%s', %d);"
	for i, c := range []struct{ name, sql, want string }{
		{"entries that do not add up", fmt.Sprintf(transfer+entry+entry, 1, 1, "posted", "BRL", 1, "customer:ana:BRL", -10, 1, "merchant:shop:BRL", 9), "add up to zero"},
		{"a transfer without entries", fmt.Sprintf(transfer, 2, 2, "posted", "BRL"), "at least two"},
		{"entries in a rejected transfer", fmt.Sprintf(transfer+entry+entry, 3, 3, "rejected", "BRL", 3, "customer:ana:BRL", -10, 3, "merchant:shop:BRL", 10), "rejected and has entries"},
		{"another currency", fmt.Sprintf(transfer+entry+entry, 4, 4, "posted", "USD", 4, "customer:ana:BRL", -10, 4, "merchant:shop:BRL", 10), "mixes currencies"},
		{"an edited entry", "update ledger.entries set amount = amount * 2", "append only"},
		{"a deleted transfer", "delete from ledger.transfers", "append only"},
		{"a wallet below zero", "update ledger.accounts set balance = -1 where id = 'customer:ana:BRL'", "wallet_not_negative"},
	} {
		err := pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
			_, err := tx.Conn().PgConn().Exec(t.Context(), c.sql).ReadAll()
			return err
		})
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%d. %s: got %v, want %q", i, c.name, err, c.want)
		}
	}
}

func TestMalformedMessagesAreNotRetried(t *testing.T) {
	pool := migrated(t)
	l := replicas(t, 1)[0]
	for _, data := range []string{`{`, `{"payment_id":"x"}`, `{"payment_id":"` + uuid.New().String() + `","customer_id":"c","merchant_id":"m","currency":"BRL","amount":0}`} {
		err := l.OnApproved(t.Context(), natsx.Message{Data: []byte(data)})
		if err == nil || !strings.HasPrefix(fmt.Sprintf("%T", err), "natsx.permanent") {
			t.Errorf("%s: %T %v", data, err, err)
		}
	}
	if n := count1(t, pool, "select count(*) from ledger.accounts"); n != 0 {
		t.Fatal("accounts were opened for nonsense")
	}
}

// The log of a pod that does not start is all there is to find the mistake.
func TestBadSettings(t *testing.T) {
	for _, c := range []struct{ name, value string }{
		{"LEDGER_STRATEGY", "fast"},
		{"LEDGER_FEE_POINTS", "2.5"},
		{"LEDGER_FEE_POINTS", "20000"},
		{"LEDGER_FEE_POINTS", "-1"},
		{"LEDGER_OPENING_BALANCE", "much"},
		{"LEDGER_OPENING_BALANCE", "-1"},
	} {
		t.Run(c.name+"="+c.value, func(t *testing.T) {
			t.Setenv(c.name, c.value)
			_, err := New(nil, nil)
			if err == nil || !strings.HasPrefix(err.Error(), fmt.Sprintf("%s=%q: choose ", c.name, c.value)) || strings.Contains(err.Error(), "%!") {
				t.Fatal(err)
			}
		})
	}
}
