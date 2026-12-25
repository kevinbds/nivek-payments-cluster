//go:build !js

package cdc

import (
	"context"
	"encoding/json"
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
	"github.com/kevinbds/nivek-payments-cluster/internal/cdc/event"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/pgxx"
	"github.com/kevinbds/nivek-payments-cluster/internal/testkit"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// database has the migration of this package and tables of its own.
func database(t *testing.T) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(testkit.Postgres(t))
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 32
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	sql, err := db.Migrations.ReadFile("migrations/0100_cdc.sql")
	if err != nil {
		t.Fatal(err)
	}
	exec(t, pool, string(sql))
	exec(t, pool, `create table t (id int primary key, v int not null, score float8); create table pair (a text, b int, v int, primary key (a, b))`)
	return pool
}

func exec(t *testing.T, db interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}, sql string, args ...any) {
	t.Helper()
	if len(args) == 0 {
		args = []any{pgx.QueryExecModeSimpleProtocol} // allows several statements
	}
	rows, err := db.Query(t.Context(), sql, args...)
	if err == nil {
		rows.Close()
		err = rows.Err()
	}
	if err != nil {
		t.Errorf("%s: %v", sql, err)
	}
}

func begin(t *testing.T, pool *pgxpool.Pool) pgx.Tx {
	t.Helper()
	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return tx
}

func end(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Error(err)
	}
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for limit := time.Now().Add(20 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(limit) {
			t.Fatal("timeout: " + what)
		}
	}
}

// The three ways to read the log that look right, and ours.
type strategy func(ctx context.Context, pool *pgxpool.Pool) func() ([]Record, error)

func naive(where string, frontier bool) strategy {
	return func(ctx context.Context, pool *pgxpool.Pool) func() ([]Record, error) {
		cursor := "0"
		return func() ([]Record, error) {
			next := cursor
			if frontier {
				if err := pool.QueryRow(ctx, `select pg_snapshot_xmin(pg_current_snapshot())::text`).Scan(&next); err != nil {
					return nil, err
				}
			}
			rows, err := pool.Query(ctx, `select pos, op, after::text from cdc.change_log where `+where+` order by pos`, cursor, next)
			if err != nil {
				return nil, err
			}
			got, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (r Record, err error) {
				var after *string
				err = row.Scan(&r.Source.LSN, &r.Op, &after)
				if after != nil {
					r.After = []byte(*after)
				}
				return r, err
			})
			cursor = next
			if !frontier && len(got) > 0 {
				cursor = fmt.Sprint(got[len(got)-1].Source.LSN)
			}
			return got, err
		}
	}
}

var strategies = map[string]strategy{
	"position":          naive(`pos > $1::text::bigint and $2::text is not null`, false),
	"position and xmin": naive(`pos > $1::text::bigint and xid < pg_snapshot_xmin(pg_current_snapshot()) and $2::text is not null`, false),
	"xid frontier":      naive(`xid >= $1::text::xid8 and xid < $2::text::xid8`, true),
	"barrier": func(ctx context.Context, pool *pgxpool.Pool) func() ([]Record, error) {
		src, pos := &triggerLog{pool: pool}, int64(0)
		return func() ([]Record, error) {
			records, next, _, err := src.Read(ctx, pos, 1000)
			pos = next
			return records, err
		}
	},
}

func values(records []Record) string {
	var out []string
	for _, r := range records {
		var row struct{ ID, V int }
		_ = json.Unmarshal(r.After, &row)
		out = append(out, fmt.Sprintf("%d=%d", row.ID, row.V))
	}
	return strings.Join(out, " ")
}

// Each schedule interleaves transactions by hand and says what every strategy
// reads. The naive ones fail exactly where the package comment says.
func TestInterleavedTransactions(t *testing.T) {
	schedules := []struct {
		name string
		run  func(t *testing.T, pool *pgxpool.Pool, read func())
		want map[string]string
	}{
		{"lower position commits later", func(t *testing.T, pool *pgxpool.Pool, read func()) {
			t1, t2 := begin(t, pool), begin(t, pool)
			exec(t, t1, `insert into t values (1, 10)`)
			exec(t, t2, `insert into t values (2, 20)`)
			end(t, t2.Commit(t.Context()))
			read()
			end(t, t1.Commit(t.Context()))
			read()
		}, map[string]string{"position": "2=20", "position and xmin": "1=10 2=20", "xid frontier": "1=10 2=20", "barrier": "1=10 2=20"}},

		{"positions and transaction ids in opposite orders", func(t *testing.T, pool *pgxpool.Pool, read func()) {
			t1, t2 := begin(t, pool), begin(t, pool)
			exec(t, t1, `select pg_current_xact_id()`)  // the smaller id
			exec(t, t2, `insert into t values (2, 20)`) // the smaller position
			exec(t, t1, `insert into t values (1, 10)`)
			end(t, t1.Commit(t.Context()))
			read()
			end(t, t2.Commit(t.Context()))
			read()
		}, map[string]string{"position": "1=10", "position and xmin": "1=10", "xid frontier": "1=10 2=20", "barrier": "2=20 1=10"}},

		{"an unrelated transaction between two changes of one row", func(t *testing.T, pool *pgxpool.Pool, read func()) {
			exec(t, pool, `insert into t values (1, 0)`)
			read()
			second, other, first := begin(t, pool), begin(t, pool), begin(t, pool)
			exec(t, second, `select pg_current_xact_id()`)
			exec(t, other, `select pg_current_xact_id()`)
			exec(t, first, `update t set v = 1 where id = 1`)
			end(t, first.Commit(t.Context()))
			exec(t, second, `update t set v = 2 where id = 1`)
			end(t, second.Commit(t.Context()))
			read()
			end(t, other.Commit(t.Context()))
			read()
		}, map[string]string{"position": "1=0 1=1 1=2", "position and xmin": "1=0 1=2", "xid frontier": "1=0 1=2 1=1", "barrier": "1=0 1=1 1=2"}},

		{"a rollback leaves a hole", func(t *testing.T, pool *pgxpool.Pool, read func()) {
			t1 := begin(t, pool)
			exec(t, t1, `insert into t values (1, 10)`)
			exec(t, pool, `insert into t values (2, 20)`)
			end(t, t1.Rollback(t.Context()))
			read()
		}, map[string]string{"position": "2=20", "position and xmin": "2=20", "xid frontier": "2=20", "barrier": "2=20"}},
	}
	for _, s := range schedules {
		t.Run(s.name, func(t *testing.T) {
			pool := database(t)
			exec(t, pool, `select cdc.attach('public', 't')`)
			got := map[string][]Record{}
			readers := map[string]func() ([]Record, error){}
			for name, f := range strategies {
				readers[name] = f(t.Context(), pool)
			}
			s.run(t, pool, func() {
				for name, read := range readers {
					records, err := read()
					if err != nil {
						t.Error(name, err)
					}
					got[name] = append(got[name], records...)
				}
			})
			for name, want := range s.want {
				if v := values(got[name]); v != want {
					t.Errorf("%s read %q, want %q", name, v, want)
				}
			}
		})
	}
}

// A long transaction that wrote nothing captured must not stop the reader.
func TestLongTransactionElsewhere(t *testing.T) {
	pool := database(t)
	exec(t, pool, `select cdc.attach('public', 't')`)
	read := strategies["barrier"](t.Context(), pool)
	exec(t, pool, `insert into t values (1, 1)`)
	if got, _ := read(); values(got) != "1=1" {
		t.Fatal(values(got))
	}
	long := begin(t, pool)
	exec(t, long, `create table elsewhere (x int)`)
	exec(t, pool, `insert into t values (2, 2)`)
	if got, err := read(); values(got) != "2=2" {
		t.Fatalf("%q %v", values(got), err)
	}
	end(t, long.Rollback(t.Context()))
}

// Many clients update the same few rows at random, with rollbacks and
// savepoints, while the service publishes. Each committed change must be in
// the stream once, and the changes of a row in the order it lived through.
func TestStorm(t *testing.T) {
	testkit.NATS(t)
	pool, mq := database(t), queue(t)
	exec(t, pool, `insert into t select g, 0 from generate_series(1, 5) g`)
	start(t, pool, mq, "public.t")
	copiedAll(t, pool, 1)
	const clients, each = 12, 60
	var wg sync.WaitGroup
	for range clients {
		wg.Go(func() {
			for range each {
				tx, err := pool.Begin(t.Context())
				if err != nil {
					t.Error(err)
					return
				}
				ids := rand.Perm(5)[:1+rand.IntN(3)]
				slices.Sort(ids) // no deadlocks
				for _, id := range ids {
					exec(t, tx, `update t set v = v + 1 where id = $1`, id+1)
					if rand.IntN(4) == 0 {
						exec(t, tx, `savepoint s`)
						exec(t, tx, `update t set v = v + 100 where id = $1`, id+1)
						exec(t, tx, `rollback to s`)
					}
					if rand.IntN(3) == 0 {
						time.Sleep(time.Duration(rand.IntN(3000)) * time.Microsecond)
					}
				}
				if rand.IntN(5) == 0 {
					end(t, tx.Rollback(t.Context()))
				} else {
					end(t, tx.Commit(t.Context()))
				}
			}
		})
	}
	wg.Wait()
	final := table(t, pool)
	total := 5
	for _, v := range final {
		total += v
	}
	eventually(t, "every change in the stream", func() bool { return messages(t, mq) >= uint64(total) })
	seen, last := map[int]int{}, int64(0)
	for _, c := range changes(t, mq) {
		if c.Source.LSN <= last {
			t.Fatalf("position %d after %d", c.Source.LSN, last)
		}
		last = c.Source.LSN
		var row struct{ ID, V int }
		_ = json.Unmarshal(c.After, &row)
		if prev, ok := seen[row.ID]; ok && c.Op != "r" && row.V != prev+1 {
			t.Fatalf("row %d went from %d to %d", row.ID, prev, row.V)
		}
		seen[row.ID] = row.V
	}
	if fmt.Sprint(seen) != fmt.Sprint(final) || messages(t, mq) != uint64(total) {
		t.Fatalf("stream ends in %v with %d messages, table in %v with %d changes", seen, messages(t, mq), final, total)
	}
}

func table(t *testing.T, pool *pgxpool.Pool) map[int]int {
	t.Helper()
	rows, err := pool.Query(t.Context(), `select id, v from t`)
	if err != nil {
		t.Fatal(err)
	}
	out := map[int]int{}
	var id, v int
	if _, err := pgx.ForEachRow(rows, []any{&id, &v}, func() error { out[id] = v; return nil }); err != nil {
		t.Fatal(err)
	}
	return out
}

func queue(t *testing.T) *natsx.Client {
	t.Helper()
	mq, err := natsx.Connect(t.Context(), "test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(mq.NC.Close)
	return mq
}

// start runs a replica and returns a function that stops it.
func start(t *testing.T, pool *pgxpool.Pool, mq *natsx.Client, tables ...string) func() {
	t.Helper()
	return launch(t, replica(pool, mq, tables...))
}

func replica(pool *pgxpool.Pool, mq *natsx.Client, tables ...string) *reader {
	r := newReader(pool, mq, tables)
	r.ttl, r.idle = 500*time.Millisecond, 5*time.Millisecond
	return r
}

func launch(t *testing.T, r *reader) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := r.run(ctx); err != nil {
			t.Error(err)
		}
	}()
	stop := sync.OnceFunc(func() { cancel(); <-done })
	t.Cleanup(stop)
	return stop
}

// copiedAll waits until n tables are captured and their old rows copied.
func copiedAll(t *testing.T, pool *pgxpool.Pool, n int) {
	t.Helper()
	eventually(t, "snapshot", func() bool {
		var done int
		err := pool.QueryRow(t.Context(), `select count(*) from cdc.tables where snapshot_done`).Scan(&done)
		return err == nil && done == n
	})
}

func messages(t *testing.T, mq *natsx.Client) uint64 {
	t.Helper()
	s, err := mq.JS.Stream(context.WithoutCancel(t.Context()), stream)
	if err != nil {
		t.Fatal(err)
	}
	return s.CachedInfo().State.Msgs
}

func changes(t *testing.T, mq *natsx.Client) (all []event.Change) {
	t.Helper()
	n := messages(t, mq)
	if n == 0 {
		return nil
	}
	c, err := mq.JS.OrderedConsumer(t.Context(), stream, jetstream.OrderedConsumerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	for uint64(len(all)) < n {
		batch, err := c.Fetch(int(min(n-uint64(len(all)), 500)), jetstream.FetchMaxWait(5*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		for m := range batch.Messages() {
			var c event.Change
			if err := json.Unmarshal(m.Data(), &c); err != nil {
				t.Fatal(err)
			}
			all = append(all, c)
		}
	}
	return all
}

// Rows that existed before the capture are copied while clients keep changing
// them. For every row, the highest position must hold the current state.
func TestSnapshotDuringWrites(t *testing.T) {
	testkit.NATS(t)
	pool, mq := database(t), queue(t)
	const rows = 4 * snapshotRows
	exec(t, pool, fmt.Sprintf(`insert into t select g, 0, g / 7.0 from generate_series(1, %d) g; insert into pair select chr(97 + g %% 5), g, g from generate_series(1, 1200) g`, rows))
	stopped := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stopped:
					return
				default:
				}
				id := 1 + rand.IntN(rows)
				if rand.IntN(10) == 0 {
					exec(t, pool, `delete from t where id = $1`, id)
				} else {
					exec(t, pool, `update t set v = v + 1 where id = $1`, id)
				}
			}
		})
	}
	start(t, pool, mq, "public.t", "public.pair")
	copiedAll(t, pool, 2)
	close(stopped)
	wg.Wait()
	eventually(t, "an empty log", func() bool {
		var left int
		err := pool.QueryRow(t.Context(), `select count(*) from cdc.change_log`).Scan(&left)
		return err == nil && left == 0
	})
	got, pairs, copied := map[int]int{}, map[string]bool{}, 0
	for _, c := range changes(t, mq) {
		if c.Op == "r" {
			copied++
		}
		if c.Source.Table == "pair" {
			pairs[string(c.After)] = true
			continue
		}
		var before, after struct{ ID, V int }
		_ = json.Unmarshal(c.Before, &before)
		_ = json.Unmarshal(c.After, &after)
		if c.Op == "d" {
			delete(got, before.ID)
		} else {
			got[after.ID] = after.V
		}
	}
	if fmt.Sprint(got) != fmt.Sprint(table(t, pool)) {
		t.Fatal("the stream does not lead to the state of the table")
	}
	if len(pairs) != 1200 || copied < 1200+rows/2 {
		t.Fatalf("%d pairs, %d rows copied", len(pairs), copied)
	}
}

// Replicas die at random moments, some without releasing the lease. The
// stream still has every change once and in order.
func TestFailover(t *testing.T) {
	testkit.NATS(t)
	pool, mq := database(t), queue(t)
	stops := []func(){start(t, pool, mq, "public.t"), start(t, pool, mq, "public.t")}
	copiedAll(t, pool, 1)
	const rows = 3000
	go func() {
		for i := range rows {
			exec(t, pool, `insert into t values ($1, $1)`, i)
		}
	}()
	for round := range 6 {
		want := uint64(rows / 8 * (round + 1))
		eventually(t, "progress", func() bool { return messages(t, mq) >= want })
		if round%2 == 0 { // a crash: nobody releases the lease, which runs out alone
			loseSave(t, pool, mq, rows)
		}
		stops[0]()
		stops = append(stops[1:], start(t, pool, mq, "public.t"))
	}
	eventually(t, "all rows", func() bool { return messages(t, mq) >= rows })
	all := changes(t, mq)
	for i := 1; i < len(all); i++ {
		if all[i].Source.LSN <= all[i-1].Source.LSN {
			t.Fatal("out of order")
		}
	}
	if len(all) != rows {
		t.Fatalf("%d messages for %d rows", len(all), rows)
	}
}

// loseSave takes the lease away between a publish and the save of its position.
// Putting an older position in the table is not the same: a save also trims the
// log, so the changes after the position that counts are always in it.
func loseSave(t *testing.T, pool *pgxpool.Pool, mq *natsx.Client, rows uint64) {
	t.Helper()
	err := pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		var saved int64
		if err := tx.QueryRow(t.Context(), `select pos from cdc.offsets for update`).Scan(&saved); err != nil {
			return err
		}
		eventually(t, "a publish without its save", func() bool {
			last, err := (&publisher{mq: mq}).resume(t.Context())
			return err == nil && last.Source.LSN > saved || messages(t, mq) >= rows
		})
		_, err := tx.Exec(t.Context(), `update cdc.offsets set epoch = epoch + 1`)
		return err
	})
	if err != nil {
		t.Error(err)
	}
}

// A replica that slept past its lease wakes up and publishes what it had
// read. The broker must refuse all of it.
func TestSleeperIsRefused(t *testing.T) {
	testkit.NATS(t)
	pool, mq := database(t), queue(t)
	exec(t, pool, `select cdc.attach('public', 't'); insert into t select g, g from generate_series(1, 20) g`)
	records, _, _, err := (&triggerLog{pool: pool}).Read(t.Context(), 0, 100)
	if err != nil || len(records) != 20 {
		t.Fatal(len(records), err)
	}
	sleeper, leader := &publisher{mq: mq, tracer: otel.Tracer("")}, &publisher{mq: mq, tracer: otel.Tracer("")}
	for _, p := range []*publisher{sleeper, leader} {
		if _, err := p.resume(t.Context()); !errors.Is(err, errEmpty) {
			t.Fatal(err)
		}
	}
	if _, err := leader.publish(t.Context(), records[:15]); err != nil {
		t.Fatal(err)
	}
	if _, err := sleeper.publish(t.Context(), records[10:]); err == nil {
		t.Fatal("the sleeper was not refused")
	}
	last, err := sleeper.resume(t.Context())
	if err != nil || last.Source.LSN != records[14].Source.LSN {
		t.Fatalf("resumed at %d, want %d, %v", last.Source.LSN, records[14].Source.LSN, err)
	}
	// The last message is a dead letter that somebody replayed.
	if err := mq.Publish(t.Context(), "cdc.public.t", "replay:1", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	if last, err = sleeper.resume(t.Context()); err != nil || last.Source.LSN != records[14].Source.LSN {
		t.Fatalf("resumed at %d behind a replay, want %d, %v", last.Source.LSN, records[14].Source.LSN, err)
	}
	if _, err := sleeper.publish(t.Context(), records[15:]); err != nil || messages(t, mq) != 21 {
		t.Fatal(messages(t, mq), err)
	}
}

// The trace of the transaction arrives in the header that the contract names,
// letter by letter.
func TestTraceInTheQueue(t *testing.T) {
	testkit.NATS(t)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	otel.SetTracerProvider(sdktrace.NewTracerProvider())
	pool, mq := database(t), queue(t)
	start(t, pool, mq, "public.t")
	copiedAll(t, pool, 1)
	ctx, span := otel.Tracer("test").Start(t.Context(), "request")
	err := pgxx.InTx(ctx, pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `insert into t values (1, 1)`)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the change", func() bool { return messages(t, mq) == 1 })
	s, err := mq.JS.Stream(t.Context(), stream)
	if err != nil {
		t.Fatal(err)
	}
	m, err := s.GetMsg(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if got := m.Header["traceparent"]; len(got) != 1 || !strings.Contains(got[0], span.SpanContext().TraceID().String()) {
		t.Fatalf("headers %v, want trace %s", m.Header, span.SpanContext().TraceID())
	}
}

// The queue lost its disk. The tables are copied again and the lake heals.
func TestNewQueue(t *testing.T) {
	broker := testkit.NATS(t)
	pool, mq := database(t), queue(t)
	exec(t, pool, `insert into t values (1, 1), (2, 2)`)
	start(t, pool, mq, "public.t")
	eventually(t, "first copy", func() bool { return messages(t, mq) == 2 })
	_ = broker
	if err := mq.JS.DeleteStream(t.Context(), stream); err != nil {
		t.Fatal(err)
	}
	for _, cfg := range natsx.Streams {
		if _, err := mq.JS.CreateOrUpdateStream(t.Context(), cfg); err != nil {
			t.Fatal(err)
		}
	}
	exec(t, pool, `insert into t values (3, 3)`)
	eventually(t, "second copy", func() bool {
		ids := map[string]bool{}
		for _, c := range changes(t, mq) {
			ids[string(c.After)] = true
		}
		return len(ids) == 3
	})
}

func TestTableRules(t *testing.T) {
	pool := database(t)
	exec(t, pool, `create table nokey (x int)`)
	fails := func(sql, want string) {
		t.Helper()
		if _, err := pool.Exec(t.Context(), sql); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v", sql, err)
		}
	}
	src := &triggerLog{pool: pool, tables: []string{"public.t"}}
	for range 2 {
		if _, err := src.Prepare(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	fails(`select cdc.attach('public', 'nokey')`, "no primary key")
	fails(`select cdc.attach('public', 'nothing')`, "does not exist")
	fails(`truncate t`, "use delete")
	exec(t, pool, `begin; set local cluster.traceparent = '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01'; insert into t values (1, 1, 0); commit`)
	exec(t, pool, `insert into t values (2, 2, 1)`)
	got, _, _, err := src.Read(t.Context(), 0, 10)
	if err != nil || len(got) != 2 || fmt.Sprint(got[0].Source.Fractional) != "[score]" || !strings.HasPrefix(got[0].Traceparent, "00-0af7") || got[1].Traceparent != "" {
		t.Fatalf("%+v %v", got, err)
	}
	src = &triggerLog{pool: pool} // no longer configured
	if _, err := src.Prepare(t.Context()); err != nil {
		t.Fatal(err)
	}
	exec(t, pool, `truncate t`)
}
