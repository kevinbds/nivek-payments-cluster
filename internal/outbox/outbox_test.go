//go:build !js

package outbox

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kevinbds/nivek-payments-cluster/db"
	"github.com/kevinbds/nivek-payments-cluster/internal/migrate"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/pgxx"
	"github.com/kevinbds/nivek-payments-cluster/internal/testkit"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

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

func emit(t *testing.T, pool *pgxpool.Pool, events ...Event) {
	t.Helper()
	if err := NewBox(Payments).InTx(t.Context(), pool, pgx.TxOptions{}, func(tx *Tx) error { return tx.Emit(t.Context(), events...) }); err != nil {
		t.Fatal(err)
	}
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("timeout: " + what)
		}
	}
}

func waitingEvents(t *testing.T, pool *pgxpool.Pool) (n int) {
	t.Helper()
	if err := pool.QueryRow(t.Context(), "select count(*) from payments.outbox where waiting").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// notebook is a broker that writes down the order of arrival, is slow and
// fails now and then. Like the real one, it ignores an id it has seen.
type notebook struct {
	mu   sync.Mutex
	seen map[string]bool
	got  []string
	busy map[string]int // publications in progress by aggregate
	bad  []string
}

func (n *notebook) Publish(_ context.Context, _, id string, data []byte) error {
	aggregate, _, _ := strings.Cut(strings.Trim(string(data), `"`), "/")
	n.mu.Lock()
	if n.busy[aggregate]++; n.busy[aggregate] > 1 {
		n.bad = append(n.bad, "two events of "+aggregate+" in flight")
	}
	n.mu.Unlock()
	time.Sleep(rand.N(3 * time.Millisecond))
	n.mu.Lock()
	defer n.mu.Unlock()
	n.busy[aggregate]--
	if rand.IntN(10) == 0 {
		return errors.New("broker is busy")
	}
	if !n.seen[id] {
		n.seen[id] = true
		n.got = append(n.got, strings.Trim(string(data), `"`))
	}
	return nil
}

func TestThreeRelaysKeepTheOrderOfEachAggregate(t *testing.T) {
	pool := migrated(t)
	const aggregates, each = 40, 8
	for i := range each {
		var events []Event
		for a := range aggregates {
			events = append(events, Event{Aggregate: fmt.Sprint(a), Subject: "payments.requested", Body: fmt.Sprintf("%d/%d", a, i)})
		}
		emit(t, pool, events...)
	}
	n := &notebook{seen: map[string]bool{}, busy: map[string]int{}}
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	for i := range 3 {
		r := &Relay{Pool: open(t), Queue: n, Table: Payments, Owner: fmt.Sprint(i), Batch: 16}
		wg.Go(func() { _ = r.Run(ctx) })
	}
	eventually(t, "an empty outbox", func() bool { return waitingEvents(t, pool) == 0 })
	cancel()
	wg.Wait()
	if len(n.bad) > 0 {
		t.Fatal(n.bad[0])
	}
	if len(n.got) != aggregates*each {
		t.Fatalf("%d events arrived, want %d", len(n.got), aggregates*each)
	}
	next := map[string]int{}
	for _, e := range n.got {
		aggregate, i, _ := strings.Cut(e, "/")
		if i != fmt.Sprint(next[aggregate]) {
			t.Fatalf("event %s arrived when %d was next", e, next[aggregate])
		}
		next[aggregate]++
	}
}

// useDB publishes for real only if the relay's single connection is free.
type useDB struct{ pool *pgxpool.Pool }

func (u useDB) Publish(ctx context.Context, _, _ string, _ []byte) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var state string
	return u.pool.QueryRow(ctx, "select state from pg_stat_activity where pid = pg_backend_pid()").Scan(&state)
}

func TestNoTransactionIsOpenWhilePublishing(t *testing.T) {
	migrated(t)
	cfg := open(t).Config()
	cfg.MaxConns = 1
	single, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer single.Close()
	emit(t, single, Event{Aggregate: "a", Subject: "payments.requested", Body: 1}, Event{Aggregate: "b", Subject: "payments.requested", Body: 2})
	r := &Relay{Pool: single, Queue: useDB{single}, Table: Payments}
	if n, err := r.Round(t.Context()); n != 2 || err != nil {
		t.Fatal(n, err)
	}
	if n := waitingEvents(t, single); n != 0 {
		t.Fatalf("%d events left", n)
	}
}

// dying publishes for real and then loses the database, like a pod killed
// between publishing and marking.
type dying struct {
	*natsx.Client
	pool *pgxpool.Pool
}

func (d dying) Publish(ctx context.Context, subject, id string, data []byte) error {
	err := d.Client.Publish(ctx, subject, id, data)
	d.pool.Close()
	return err
}

func TestCrashBetweenPublishAndMark(t *testing.T) {
	testkit.NATS(t)
	pool := migrated(t)
	queue, err := natsx.Connect(t.Context(), "test")
	if err != nil {
		t.Fatal(err)
	}
	defer queue.Close()
	emit(t, pool, Event{Aggregate: "a", Subject: "payments.requested", Body: "first"})
	emit(t, pool, Event{Aggregate: "a", Subject: "payments.requested", Body: "second"})

	victim := open(t)
	const lease = 700 * time.Millisecond
	if _, err := (&Relay{Pool: victim, Queue: dying{queue, victim}, Table: Payments, Lease: lease}).Round(t.Context()); err == nil {
		t.Fatal("the victim survived")
	}
	survivor := &Relay{Pool: pool, Queue: queue, Table: Payments, Lease: lease}
	// The lease still protects the event, and the second one waits for it.
	if n, err := survivor.Round(t.Context()); n != 0 || err != nil {
		t.Fatal(n, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = survivor.Run(ctx) }()
	eventually(t, "an empty outbox", func() bool { return waitingEvents(t, pool) == 0 })

	stream, err := queue.JS.Stream(t.Context(), "PAYMENTS")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for seq := uint64(1); seq <= stream.CachedInfo().State.LastSeq; seq++ {
		m, err := stream.GetMsg(t.Context(), seq)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, string(m.Data))
	}
	if !slices.Equal(got, []string{`"first"`, `"second"`}) {
		t.Fatalf("the stream holds %v", got)
	}
	var attempts int
	if err := pool.QueryRow(t.Context(), "select attempts from payments.outbox order by id limit 1").Scan(&attempts); err != nil || attempts != 2 {
		t.Fatalf("published in %d attempts, want 2: %v", attempts, err)
	}
}

// Somebody deletes the stream, or the broker comes back with an empty volume.
// The service has to end, because only a new Connect declares the streams.
func TestRunEndsWhenTheStreamIsGone(t *testing.T) {
	testkit.NATS(t)
	pool := migrated(t)
	queue, err := natsx.Connect(t.Context(), "test")
	if err != nil {
		t.Fatal(err)
	}
	defer queue.Close()
	if err := queue.JS.DeleteStream(t.Context(), "PAYMENTS"); err != nil {
		t.Fatal(err)
	}
	emit(t, pool, Event{Aggregate: "a", Subject: "payments.requested", Body: 1})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if err := (&Relay{Pool: pool, Queue: queue, Table: Payments}).Run(ctx); !errors.Is(err, jetstream.ErrNoStreamResponse) {
		t.Fatal(err)
	}
	if n := waitingEvents(t, pool); n != 1 {
		t.Fatalf("%d events left, want the one that could not leave", n)
	}
	queue.NC.Close()
	if _, err := pool.Exec(ctx, "update payments.outbox set locked_until = null"); err != nil {
		t.Fatal(err)
	}
	if err := (&Relay{Pool: pool, Queue: queue, Table: Payments}).Run(ctx); !errors.Is(err, nats.ErrConnectionClosed) {
		t.Fatal(err)
	}
}

// The network forgets a connection, and nobody hears about it.
func TestLostAnswerOfPostgres(t *testing.T) {
	pool := migrated(t)
	proxy := testkit.NewProxy(t, fmt.Sprintf("127.0.0.1:%d", pool.Config().ConnConfig.Port))
	t.Setenv("DATABASE_URL", "postgres://postgres@"+proxy.Addr+"/postgres?sslmode=disable")
	relay := &Relay{Pool: open(t), Queue: publisher(func(context.Context) error { return nil }), Table: Payments, Lease: 300 * time.Millisecond}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	emit(t, pool, Event{Aggregate: "a", Subject: "s", Body: 1})
	proxy.Lose(true)
	if _, err := relay.Round(ctx); err == nil || ctx.Err() != nil {
		t.Fatal("the round waits for an answer that will not come", err)
	}
	proxy.Lose(false)
	eventually(t, "the event", func() bool { n, _ := relay.Round(ctx); return n == 1 })
}

type publisher func(ctx context.Context) error

func (p publisher) Publish(ctx context.Context, _, _ string, _ []byte) error { return p(ctx) }

// An answer of the broker can get lost too, and the other events of the table
// must not wait for it until the lease ends.
func TestPublishingHasItsOwnDeadline(t *testing.T) {
	pool := migrated(t)
	emit(t, pool, Event{Aggregate: "a", Subject: "s", Body: 1})
	var left time.Duration
	r := &Relay{Pool: pool, Table: Payments, Queue: publisher(func(ctx context.Context) error {
		end, _ := ctx.Deadline()
		left = time.Until(end)
		return nil
	})}
	if n, err := r.Round(t.Context()); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	if left <= 0 || left > publishTime {
		t.Fatalf("the broker has %v to answer", left)
	}
}

// After an hour with a full queue the pause must still be short, and the
// error must be the one of the queue.
func TestManyAttempts(t *testing.T) {
	pool := migrated(t)
	emit(t, pool, Event{Aggregate: "a", Subject: "s", Body: 1})
	if _, err := pool.Exec(t.Context(), "update payments.outbox set attempts = 1023"); err != nil {
		t.Fatal(err)
	}
	full := errors.New("the stream is full")
	r := &Relay{Pool: pool, Queue: publisher(func(context.Context) error { return full }), Table: Payments}
	if n, err := r.Round(t.Context()); n != 0 || !errors.Is(err, full) {
		t.Fatal(n, err)
	}
	var pause float64
	if err := pool.QueryRow(t.Context(), "select extract(epoch from locked_until - now())::float8 from payments.outbox").Scan(&pause); err != nil || pause > 3 {
		t.Fatalf("the event waits %v s: %v", pause, err)
	}
	// Also when the database cannot write it down.
	if _, err := pool.Exec(t.Context(), "update payments.outbox set locked_until = null"); err != nil {
		t.Fatal(err)
	}
	victim := open(t)
	r = &Relay{Pool: victim, Queue: publisher(func(context.Context) error { victim.Close(); return full }), Table: Payments}
	if _, err := r.Round(t.Context()); !errors.Is(err, full) {
		t.Fatal(err)
	}
}

func TestEventsNeedACommit(t *testing.T) {
	pool := migrated(t)
	failure := errors.New("changed my mind")
	err := NewBox(Payments).InTx(t.Context(), pool, pgx.TxOptions{}, func(tx *Tx) error {
		if err := tx.Emit(t.Context(), Event{Aggregate: "a", Subject: "payments.requested", Body: 1}); err != nil {
			return err
		}
		return failure
	})
	if !errors.Is(err, failure) || waitingEvents(t, pool) != 0 {
		t.Fatal("an event survived the rollback", err)
	}
}

func TestJanitor(t *testing.T) {
	pool := migrated(t)
	emit(t, pool, Event{Aggregate: "old", Subject: "s", Body: 1}, Event{Aggregate: "new", Subject: "s", Body: 1}, Event{Aggregate: "waiting", Subject: "s", Body: 1})
	if _, err := pool.Exec(t.Context(), `update payments.outbox set published_at = now() - case aggregate_id when 'old' then interval '1 hour' else interval '1 minute' end where aggregate_id <> 'waiting'`); err != nil {
		t.Fatal(err)
	}
	if err := (&Janitor{Pool: pool, Keep: 10 * time.Minute, Vacuum: []string{Payments}}).Clean(t.Context()); err != nil {
		t.Fatal(err)
	}
	rows, _ := pool.Query(t.Context(), "select aggregate_id from payments.outbox order by id")
	left, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || !slices.Equal(left, []string{"new", "waiting"}) {
		t.Fatal(left, err)
	}
}
