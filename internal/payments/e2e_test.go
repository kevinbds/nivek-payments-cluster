//go:build !js

package payments_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kevinbds/nivek-payments-cluster/db"
	"github.com/kevinbds/nivek-payments-cluster/internal/ledger"
	"github.com/kevinbds/nivek-payments-cluster/internal/migrate"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/outbox"
	"github.com/kevinbds/nivek-payments-cluster/internal/payments"
	"github.com/kevinbds/nivek-payments-cluster/internal/payments/api"
	"github.com/kevinbds/nivek-payments-cluster/internal/payments/processor"
	"github.com/kevinbds/nivek-payments-cluster/internal/pgxx"
	"github.com/kevinbds/nivek-payments-cluster/internal/testkit"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// spans and metrics collect what the tests of this package leave.
var (
	spans   = tracetest.NewInMemoryExporter()
	metrics = sdkmetric.NewManualReader()
	said    = &lines{Handler: slog.DiscardHandler, byTrace: map[string][]string{}}
)

// lines keeps what the services log about each trace.
type lines struct {
	slog.Handler
	mu      sync.Mutex
	byTrace map[string][]string
}

func (l *lines) Enabled(context.Context, slog.Level) bool { return true }

func (l *lines) Handle(ctx context.Context, r slog.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	id := trace.SpanContextFromContext(ctx).TraceID().String()
	l.byTrace[id] = append(l.byTrace[id], r.Message)
	return nil
}

func (l *lines) of(id string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.byTrace[id])
}

func TestMain(m *testing.M) {
	runAsPod() // see chaos_test.go
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(spans)))
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(metrics)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	slog.SetDefault(slog.New(slog.NewMultiHandler(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}), said)))
	os.Exit(m.Run())
}

// platform is the payments side of the system, with every pod as a goroutine
// that has its own connections. The Python fraud model is a goroutine too.
type platform struct {
	*testing.T
	pool *pgxpool.Pool
	url  string
}

func newPlatform(t *testing.T) *platform {
	t.Helper()
	testkit.NATS(t)
	testkit.Postgres(t)
	return connect(t)
}

func connect(t *testing.T) *platform {
	t.Helper()
	p := &platform{T: t}
	p.pool = p.open()
	if _, err := migrate.Up(t.Context(), p.pool, db.Migrations); err != nil {
		t.Fatal(err)
	}
	return p
}

func (p *platform) open() *pgxpool.Pool {
	p.Helper()
	pool, err := pgxx.Open(p.Context(), "test")
	if err != nil {
		p.Fatal(err)
	}
	p.Cleanup(pool.Close)
	return pool
}

func (p *platform) queue() *natsx.Client {
	p.Helper()
	q, err := natsx.Connect(p.Context(), "test")
	if err != nil {
		p.Fatal(err)
	}
	p.Cleanup(q.Close)
	return q
}

// pod runs f until the returned function is called or the test ends. It may
// not end by itself.
func (p *platform) pod(f func(context.Context) error) (kill func()) {
	ctx, cancel := context.WithCancel(p.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := f(ctx); err != nil && ctx.Err() == nil {
			p.Error("a pod stopped:", err)
		}
	}()
	kill = func() { cancel(); <-done }
	p.Cleanup(kill)
	return kill
}

func (p *platform) startAPI(q *natsx.Client) {
	p.Helper()
	s, err := api.New(p.open())
	if err != nil {
		p.Fatal(err)
	}
	s.Connect(q)
	web := httptest.NewServer(otelhttp.NewHandler(s.Handler(), "http"))
	p.Cleanup(web.Close)
	p.url = web.URL
}

func (p *platform) startRelay(q *natsx.Client) {
	p.Helper()
	pool := p.open()
	for _, table := range []string{outbox.Payments, outbox.Ledger} {
		r := &outbox.Relay{Pool: pool, Queue: q, Table: table}
		p.pod(r.Run)
	}
}

func (p *platform) startProcessor(q *natsx.Client) {
	p.Helper()
	s := processor.New(p.open(), q)
	p.pod(func(ctx context.Context) error { return s.Consume(ctx, q, 4) })
}

func (p *platform) startLedger(q *natsx.Client) {
	p.Helper()
	l, err := ledger.New(p.open(), q)
	if err != nil {
		p.Fatal(err)
	}
	p.consumeApproved(q, l.OnApproved)
}

func (p *platform) consumeApproved(q *natsx.Client, h natsx.Handler) {
	p.pod(func(ctx context.Context) error {
		return q.Consume(ctx, natsx.Consumer{Stream: "PAYMENTS", Name: "ledger", Subjects: []string{payments.SubjectApproved}, Concurrency: 4}, h)
	})
}

// startScorer declines payments of 1000.00 or more.
func (p *platform) startScorer(q *natsx.Client) {
	p.pod(func(ctx context.Context) error {
		return q.Consume(ctx, natsx.Consumer{Stream: "PAYMENTS", Name: "antifraud", Subjects: []string{payments.SubjectRequested}, Concurrency: 4},
			func(ctx context.Context, m natsx.Message) error {
				var ev payments.RequestedEvent
				if err := json.Unmarshal(m.Data, &ev); err != nil {
					return natsx.Permanent(err)
				}
				return q.PublishJSON(ctx, payments.SubjectScored, "scored:"+ev.PaymentID, score(ev.PaymentID, ev.Amount))
			})
	})
}

func score(id string, amount int64) payments.ScoredEvent {
	if amount >= 100_000 {
		return payments.ScoredEvent{PaymentID: id, Score: 0.9, Decision: "decline", Reasons: []string{"amount"}, Model: "test"}
	}
	return payments.ScoredEvent{PaymentID: id, Score: 0.1, Decision: "approve", Reasons: []string{}, Model: "test"}
}

func (p *platform) startAll(relays, processors, ledgers int) {
	p.Helper()
	p.startAPI(p.queue())
	p.startScorer(p.queue())
	for range relays {
		p.startRelay(p.queue())
	}
	for range processors {
		p.startProcessor(p.queue())
	}
	for range ledgers {
		p.startLedger(p.queue())
	}
}

func (p *platform) pay(key, customer, merchant string, amount int64) string {
	p.Helper()
	body := fmt.Sprintf(`{"merchant_id":%q,"customer_id":%q,"amount":%d,"currency":"BRL","method":"pix","country":"BR","device_id":"d"}`, merchant, customer, amount)
	req, _ := http.NewRequestWithContext(p.Context(), "POST", p.url+"/v1/payments", strings.NewReader(body))
	req.Header.Set("Idempotency-Key", key)
	req.Header.Set("Content-Type", "application/json")
	var made struct{ ID string }
	if status := p.do(req, &made); status != http.StatusAccepted {
		p.Errorf("payment refused: %d", status)
	}
	return made.ID
}

func (p *platform) do(req *http.Request, v any) int {
	p.Helper()
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		p.Error(err)
		return 0
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	if err := json.Unmarshal(b, v); err != nil {
		p.Errorf("%v: %s", err, b)
	}
	return res.StatusCode
}

type invariants struct {
	OK             bool
	Violations     []string
	DoublePostings int64 `json:"double_postings"`
	StuckPayments  int64 `json:"stuck_payments"`
	Ledger         []struct {
		LostDebits    int64 `json:"lost_debits"`
		LostCredits   int64 `json:"lost_credits"`
		WrongBalances int64 `json:"wrong_balances"`
		Difference    int64
	}
}

func (p *platform) invariants() (r invariants) {
	p.Helper()
	req, _ := http.NewRequestWithContext(p.Context(), "GET", p.url+"/v1/invariants", nil)
	p.do(req, &r)
	return r
}

func (p *platform) count(sql string, args ...any) (n int64) {
	p.Helper()
	if err := p.pool.QueryRow(p.Context(), sql, args...).Scan(&n); err != nil {
		p.Fatal(err)
	}
	return n
}

func (p *platform) statuses() map[payments.Status]int {
	p.Helper()
	rows, err := p.pool.Query(p.Context(), "select status, count(*) from payments.payments group by status")
	if err != nil {
		p.Fatal(err)
	}
	all := map[payments.Status]int{}
	var s payments.Status
	var n int
	if _, err := pgx.ForEachRow(rows, []any{&s, &n}, func() error { all[s] = n; return nil }); err != nil {
		p.Fatal(err)
	}
	return all
}

func (p *platform) eventually(what string, limit time.Duration, ok func() bool) {
	p.Helper()
	for end := time.Now().Add(limit); !ok(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			p.Fatalf("timeout: %s. Payments: %v", what, p.statuses())
		}
	}
}

func (p *platform) finished(n int) {
	p.Helper()
	p.eventually(fmt.Sprint(n, " finished payments"), 40*time.Second, func() bool {
		s := p.statuses()
		return s[payments.Settled]+s[payments.Declined]+s[payments.Failed] == n
	})
}

func (p *platform) history(id string) (all []string) {
	p.Helper()
	rows, _ := p.pool.Query(p.Context(), "select status from payments.transitions where payment_id = $1 order by id", id)
	all, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		p.Fatal(err)
	}
	return all
}

func TestFullPath(t *testing.T) {
	t.Setenv("LEDGER_OPENING_BALANCE", "50000")
	p := newPlatform(t)
	// The change log of the lake continues the trace too.
	if _, err := p.pool.Exec(t.Context(), "select cdc.attach(split_part(n, '.', 1), split_part(n, '.', 2)) from unnest($1::text[]) n",
		[]string{"payments.payments", "ledger.accounts", "ledger.entries"}); err != nil {
		t.Fatal(err)
	}
	p.startAll(2, 2, 3)
	spans.Reset()
	var wg sync.WaitGroup
	const n = 120
	ids := make([]string, n)
	for worker := range 8 {
		wg.Go(func() {
			for i := worker; i < n; i += 8 {
				switch {
				case i%10 == 3: // too much for the model
					ids[i] = p.pay(fmt.Sprint("k", i), "rich", "shop", 200_000)
				case i%10 == 7: // too much for the wallet
					ids[i] = p.pay(fmt.Sprint("k", i), "poor", "shop", 60_000)
				default:
					ids[i] = p.pay(fmt.Sprint("k", i), fmt.Sprint("c", i%5), "shop", 100)
				}
			}
		})
	}
	wg.Wait()
	p.finished(n)
	if s := p.statuses(); s[payments.Settled] != 96 || s[payments.Declined] != 12 || s[payments.Failed] != 12 {
		t.Fatal(s)
	}
	if r := p.invariants(); !r.OK {
		t.Fatalf("%+v", r)
	}
	if got := p.history(ids[0]); !slices.Equal(got, []string{"received", "scored", "approved", "settled"}) {
		t.Fatal(got)
	}
	p.eventually("an empty outbox", 10*time.Second, func() bool {
		return p.count("select (select count(*) from payments.outbox where waiting) + (select count(*) from ledger.outbox where waiting)") == 0
	})

	// One request, one trace: from the HTTP route to the last event, through
	// two outboxes and three consumers.
	var trace string
	if err := p.pool.QueryRow(t.Context(), "select distinct trace_id from payments.transitions where payment_id = $1", ids[0]).Scan(&trace); err != nil {
		t.Fatal("the history does not have one single trace:", err)
	}
	const logged = "select count(*) from cdc.change_log where split_part(traceparent, '-', 2) = $1 and table_name = "
	if n := p.count(logged+"'payments'", trace); n != 4 {
		t.Errorf("the change log has %d statuses of the payment in the trace, want 4", n)
	}
	// The payment that opens the wallet has the legs of the opening in its trace too.
	if n := p.count(logged+"'entries' and after->>'transfer_id' in (select id::text from ledger.transfers where payment_id = $2)", trace, ids[0]); n != 3 {
		t.Errorf("the change log has %d legs of the payment in the trace, want 3", n)
	}
	if n := p.count("select count(*) from cdc.change_log where traceparent is null"); n != 0 {
		t.Errorf("%d changes without a trace", n)
	}
	var names []string
	for _, s := range spans.GetSpans() {
		if s.SpanContext.TraceID().String() == trace {
			names = append(names, s.Name)
		}
	}
	for _, want := range []string{"POST /v1/payments", "payments.create", "publish payments.requested", "process payments.requested", "publish payments.scored", "process payments.scored",
		"payment.change", "publish payments.approved", "process payments.approved", "ledger.post", "publish ledger.posted", "process ledger.posted", "publish payments.settled"} {
		if !slices.Contains(names, want) {
			t.Errorf("the trace has no span %q: %v", want, names)
		}
	}

	// And one line for each service that decided something.
	for i, want := range map[int][]string{
		0: {"payment received", "money moved", "payment settled"},
		3: {"payment received", "payment declined"},
		7: {"payment received", "transfer refused", "payment failed"},
	} {
		if err := p.pool.QueryRow(t.Context(), "select distinct trace_id from payments.transitions where payment_id = $1", ids[i]).Scan(&trace); err != nil {
			t.Fatal(err)
		}
		if got := said.of(trace); !slices.Equal(got, want) {
			t.Errorf("payment %d logged %q, want %q", i, got, want)
		}
	}
}

func TestLogKeepsToTracedPayments(t *testing.T) {
	id := trace.TraceID(uuid.New())
	with := func(flags trace.TraceFlags) context.Context {
		return trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: id, SpanID: trace.SpanID{1}, TraceFlags: flags}))
	}
	payments.Log(with(trace.FlagsSampled), "first of the batch")
	payments.Log(with(0), "one of the others")
	if got := said.of(id.String()); !slices.Equal(got, []string{"first of the batch"}) {
		t.Error(got)
	}
}

// Every message arrives three times, in any order, at two processors.
func TestDuplicatedAndReorderedDeliveries(t *testing.T) {
	p := newPlatform(t)
	q := p.queue()
	p.startAPI(q)
	const n = 40
	var ids []string
	var messages []natsx.Message
	for i := range n {
		id := p.pay(fmt.Sprint("k", i), "ana", "shop", 100)
		ids = append(ids, id)
		scored, _ := json.Marshal(score(id, 100))
		posted, _ := json.Marshal(payments.LedgerEvent{PaymentID: id, TransferID: uuid.New().String(), Status: "posted"})
		for range 3 {
			messages = append(messages, natsx.Message{Subject: payments.SubjectScored, Data: scored}, natsx.Message{Subject: payments.SubjectLedgerPosted, Data: posted})
		}
	}
	rand.Shuffle(len(messages), func(i, j int) { messages[i], messages[j] = messages[j], messages[i] })

	work := make(chan natsx.Message, len(messages)*100)
	for _, m := range messages {
		work <- m
	}
	var left sync.WaitGroup
	left.Add(len(messages))
	var early sync.Map
	for range 2 {
		s := processor.New(p.open(), q)
		handlers := map[string]natsx.Handler{payments.SubjectScored: s.OnScored, payments.SubjectLedgerPosted: s.OnLedger}
		for range 4 {
			go func() {
				for m := range work {
					if err := handlers[m.Subject](t.Context(), m); err != nil {
						early.Store(string(m.Data), true)
						work <- m // the queue delivers it again
						continue
					}
					left.Done()
				}
			}()
		}
	}
	left.Wait()
	close(work)
	seen := 0
	early.Range(func(any, any) bool { seen++; return true })
	if seen == 0 {
		t.Fatal("no message arrived too early, so the order was not tested")
	}
	for _, id := range ids {
		if got := p.history(id); !slices.Equal(got, []string{"received", "scored", "approved", "settled"}) {
			t.Fatalf("%s: %v", id, got)
		}
	}
	if events := p.count("select count(*) from payments.outbox"); events != 3*n {
		t.Fatalf("%d events, want requested, approved and settled once per payment", events)
	}

	// A message that contradicts what happened is for a person to read.
	s := processor.New(p.open(), q)
	rejected, _ := json.Marshal(payments.LedgerEvent{PaymentID: ids[0], Status: "rejected", Reason: "insufficient_funds"})
	if err := s.OnLedger(t.Context(), natsx.Message{Data: rejected}); err == nil || !strings.HasPrefix(fmt.Sprintf("%T", err), "natsx.permanent") {
		t.Fatalf("%T %v", err, err)
	}
	unknown, _ := json.Marshal(score(uuid.New().String(), 1))
	if err := s.OnScored(t.Context(), natsx.Message{Data: unknown}); !errors.Is(err, payments.ErrNotFound) {
		t.Fatal("a payment that is not there yet must be retried:", err)
	}
}

func TestDatabaseRefusesBadTransitions(t *testing.T) {
	p := newPlatform(t)
	p.startAPI(p.queue())
	id := p.pay("k", "ana", "shop", 100)
	for _, to := range payments.Statuses {
		_, err := p.pool.Exec(t.Context(), "update payments.payments set status = $2 where id = $1", id, string(to))
		allowed := payments.Received.CanBecome(to) || to == payments.Received
		if (err == nil) != allowed {
			t.Errorf("received to %s: %v", to, err)
		}
		if err == nil && to != payments.Received { // back to the start, around the trigger
			if _, err := p.pool.Exec(t.Context(), `begin; alter table payments.payments disable trigger user; update payments.payments set status = 'received';
				alter table payments.payments enable trigger user; commit`, pgx.QueryExecModeSimpleProtocol); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := p.pool.Exec(t.Context(), `insert into payments.payments (id, merchant_id, customer_id, amount, currency, method, country, device_id, idempotency_key, status)
		values (gen_random_uuid(), 'm', 'c', 1, 'BRL', 'pix', 'BR', 'd', 'k2', 'settled')`); err == nil {
		t.Error("a payment was born settled")
	}
}

// The API stores payments while nothing else runs. Later the relay starts and
// everything is processed, as after a crash between the commit and the queue.
func TestCrashBetweenCommitAndPublish(t *testing.T) {
	p := newPlatform(t)
	q := p.queue()
	p.startAPI(q)
	for i := range 10 {
		p.pay(fmt.Sprint("k", i), "ana", "shop", 100)
	}
	p.startScorer(q)
	p.startProcessor(q)
	p.startLedger(q)
	p.startRelay(q)
	p.finished(10)
	if r := p.invariants(); !r.OK {
		t.Fatalf("%+v", r)
	}
}

// The same crash without the outbox loses the payment for good.
func TestDualWriteLosesEvents(t *testing.T) {
	t.Setenv("LAB_DISABLE_OUTBOX", "true")
	nats := testkit.NATS(t)
	testkit.Postgres(t)
	p := connect(t)
	q := p.queue()
	p.startAPI(q)
	p.startScorer(q)
	p.startProcessor(q)
	p.startLedger(q)
	for i := range 5 { // nothing fails, nothing is lost
		p.pay(fmt.Sprint("k", i), "ana", "shop", 100)
	}
	p.finished(5)

	// The queue goes away between the commit and the publication.
	nats.Shutdown()
	body := `{"merchant_id":"shop","customer_id":"ana","amount":100,"currency":"BRL","method":"pix","country":"BR","device_id":"d"}`
	send := func() int {
		req, _ := http.NewRequestWithContext(t.Context(), "POST", p.url+"/v1/payments", strings.NewReader(body))
		req.Header.Set("Idempotency-Key", "unlucky")
		req.Header.Set("Content-Type", "application/json")
		var ignored json.RawMessage
		return p.do(req, &ignored)
	}
	if status := send(); status != http.StatusInternalServerError {
		t.Fatal(status)
	}
	// The client repeats, as it should, and gets a payment that will never
	// move: the key says that it is done.
	if status := send(); status != http.StatusAccepted {
		t.Fatal(status)
	}
	if n := p.count("select count(*) from payments.payments where status = 'received'"); n != 1 {
		t.Fatalf("%d payments waiting", n)
	}
	if n := p.count("select count(*) from payments.outbox"); n != 0 {
		t.Fatalf("%d events in the outbox", n)
	}
	if _, err := p.pool.Exec(t.Context(), "update payments.payments set updated_at = now() - interval '1 minute' where status = 'received'"); err != nil {
		t.Fatal(err)
	}
	if r := p.invariants(); r.OK || r.StuckPayments != 1 {
		t.Fatalf("%+v", r)
	}
}

// The whole path on one Postgres session, with each strategy and three
// ledgers. Nothing may wait for something that needs the session.
//
// ONE_SESSION_DATABASE_URL points it to an empty PGlite behind a pooler
// instead, which is what the browser runs.
func TestOneSession(t *testing.T) {
	testkit.NATS(t)
	if url := os.Getenv("ONE_SESSION_DATABASE_URL"); url != "" {
		t.Setenv("DATABASE_URL", url)
	} else {
		t.Setenv("DATABASE_URL", oneSession(t, testkit.Postgres(t)))
	}
	total := 0
	for _, strategy := range []string{"atomic", "optimistic", "pessimistic", "serializable", "shuffled", "naive"} {
		t.Run(strategy, func(t *testing.T) {
			if strategy == "shuffled" {
				strategy = "pessimistic"
				t.Setenv("LAB_SHUFFLE_LOCKS", "true")
			}
			t.Setenv("LEDGER_STRATEGY", strategy)
			p := connect(t)
			reasons := []string{"stale_version", "serialization_failure", "deadlock"}
			before := map[string]int64{}
			for _, reason := range reasons {
				before[reason] = p.retries(strategy, reason)
			}
			p.startAll(2, 1, 3)
			var wg sync.WaitGroup
			for worker := range 6 {
				wg.Go(func() {
					for i := range 20 {
						p.pay(fmt.Sprint(t.Name(), worker, "-", i), "ana", "shop", 100)
					}
				})
			}
			wg.Wait()
			total += 120
			p.finished(total)
			r := p.invariants()
			t.Logf("%+v", r)
			if r.OK == (strategy == "naive") {
				t.Fatalf("%+v", r)
			}
			// Two transactions never overlap here, so Postgres has nothing to
			// refuse. Only a stale version can happen: that read is outside.
			for _, reason := range reasons {
				n := p.retries(strategy, reason) - before[reason]
				if (n > 0) != (strategy == "optimistic" && reason == "stale_version") {
					t.Errorf("%d retries because of %s", n, reason)
				}
			}
		})
	}
}
