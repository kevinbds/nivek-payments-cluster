//go:build !js

package cdc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kevinbds/nivek-payments-cluster/db"
	"github.com/kevinbds/nivek-payments-cluster/internal/cdc/event"
	"github.com/kevinbds/nivek-payments-cluster/internal/migrate"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/pgxx"
	"github.com/kevinbds/nivek-payments-cluster/internal/testkit"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

// A row too large for a message must not stop the others.
func TestLargeChanges(t *testing.T) {
	testkit.NATS(t)
	pool, mq := database(t), queue(t)
	exec(t, pool, `create table wide (id int primary key, note text)`)
	start(t, pool, mq, "public.wide")
	copiedAll(t, pool, 1)
	for _, sql := range []string{
		`insert into wide values (1, repeat('<', 200000))`,
		`insert into wide values (2, repeat('a', 600000))`,
		`update wide set note = repeat('b', 600000) where id = 2`, // both versions do not fit together
		`insert into wide values (3, repeat('a', 2 << 20))`,
		`insert into wide values (4, '')`,
		`delete from wide where id = 3`,
		`insert into wide values (5, '')`,
	} {
		exec(t, pool, sql)
	}
	eventually(t, "the changes that fit", func() bool { return messages(t, mq) == 5 })
	var got string
	for _, c := range changes(t, mq) {
		var row struct{ ID int }
		_ = json.Unmarshal(c.After, &row)
		got += fmt.Sprint(c.Op, row.ID, " ")
		if string(c.Before) != "null" {
			t.Errorf("%s has %d bytes of before", c.Op, len(c.Before))
		}
	}
	if got != "c1 c2 u2 c4 c5 " {
		t.Fatal(got)
	}
	dlq, err := mq.JS.Stream(t.Context(), "DLQ")
	if err != nil {
		t.Fatal(err)
	}
	m, err := dlq.GetMsg(t.Context(), 1)
	if err != nil || dlq.CachedInfo().State.Msgs != 2 {
		t.Fatalf("%+v %v", dlq.CachedInfo().State, err)
	}
	if m.Subject != "dlq.cdc.cdc.public.wide" || !strings.Contains(string(m.Data), `"before":null,"after":null`) || !strings.Contains(m.Header.Get(natsx.HeaderDeadReason), "2097") {
		t.Fatalf("%s %s %v", m.Subject, m.Data, m.Header)
	}
	if _, _, err := mq.Replay(t.Context(), 1); !errors.Is(err, natsx.ErrNotReplayable) {
		t.Fatal(err)
	}
}

// A replica reads the changes that a full stream refuses again and again, and
// the one behind them that never fits. Only its last turn makes a dead letter.
func TestLargeChangeBehindARefusal(t *testing.T) {
	testkit.NATS(t)
	mq := queue(t)
	change := func(pos int64, op string, before, after int) Record {
		r := Record{Change: event.Change{Op: op, Source: event.Origin{Schema: "public", Table: "wide", LSN: pos}}}
		r.Before, _ = json.Marshal(strings.Repeat("b", before))
		r.After, _ = json.Marshal(strings.Repeat("a", after))
		return r
	}
	records := []Record{change(1, "c", 0, 1), change(2, "c", 0, 2<<20), change(3, "c", 0, 1)}
	p := &publisher{mq: mq, tracer: otel.Tracer(""), last: 7} // so the stream refuses the first
	if done, err := p.publish(t.Context(), records); done != 0 || err == nil {
		t.Fatal(done, err)
	}
	dead := func() uint64 {
		dlq, err := mq.JS.Stream(t.Context(), "DLQ")
		if err != nil {
			t.Fatal(err)
		}
		return dlq.CachedInfo().State.Msgs
	}
	if n := dead(); n != 0 {
		t.Fatalf("%d dead letters for a change that comes again", n)
	}
	p.last = 0
	if done, err := p.publish(t.Context(), records); done != 3 || err != nil || dead() != 1 || messages(t, mq) != 2 {
		t.Fatal(done, err, dead(), messages(t, mq))
	}
	// An update that has room for everything but its trace.
	otel.SetTextMapPropagator(propagation.TraceContext{})
	room := sort.Search(1<<20, func(before int) bool {
		b, _ := json.Marshal(change(4, "u", before, 1).Change)
		return !mq.Fits(&nats.Msg{Subject: "cdc.public.wide", Data: b, Header: nats.Header{jetstream.MsgIDHeader: {"cdc:4"}}})
	})
	update := change(4, "u", room-1, 1)
	update.Traceparent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	if done, err := p.publish(t.Context(), []Record{update}); done != 1 || err != nil || dead() != 1 || messages(t, mq) != 3 {
		t.Fatal(done, err, dead(), messages(t, mq))
	}
}

// While nothing empties the stream, a replica must not send the same changes
// all the time.
func TestFullStream(t *testing.T) {
	testkit.NATS(t)
	pool, mq := database(t), queue(t)
	var cfg jetstream.StreamConfig
	for _, s := range natsx.Streams {
		if s.Name == stream {
			cfg = s
		}
	}
	space := cfg.MaxBytes
	resize := func(bytes int64) {
		cfg.MaxBytes = bytes
		if _, err := mq.JS.UpdateStream(t.Context(), cfg); err != nil {
			t.Fatal(err)
		}
	}
	resize(64 << 10)
	r := replica(pool, mq, "public.t")
	launch(t, r)
	copiedAll(t, pool, 1)
	exec(t, pool, `insert into t select g, g from generate_series(1, 1000) g`)
	eventually(t, "a full stream", func() bool { return r.status.Load().Error != "" })
	before := mq.NC.Stats().OutMsgs
	time.Sleep(time.Second)
	if sent := mq.NC.Stats().OutMsgs - before; sent > 6000 {
		t.Errorf("%d messages in a second for a stream that is full", sent)
	}
	if st, n := r.status.Load(), messages(t, mq); n == 0 || n == 1000 || uint64(st.Published) != n {
		t.Errorf("%d messages in the stream, the status is %+v", n, st)
	}
	resize(space)
	eventually(t, "the others", func() bool { return messages(t, mq) == 1000 && r.status.Load().Published == 1000 })
	if e := r.status.Load().Error; e != "" {
		t.Error(e)
	}
}

// Postgres starts from a backup, or without its last changes, and hands out
// positions that the queue has already. No change may be missing.
func TestOlderDatabase(t *testing.T) {
	for name, c := range map[string]struct{ rows, skipped int }{
		"positions behind the queue":          {15, 0},
		"positions past the queue":            {25, 0},
		"a sequence that skips after a crash": {15, 25}, // Postgres does this, with up to 32 positions
	} {
		t.Run(name, func(t *testing.T) {
			testkit.NATS(t)
			pool, mq := database(t), queue(t)
			stop := start(t, pool, mq, "public.t")
			copiedAll(t, pool, 1)
			var backup int64
			exec(t, pool, `insert into t select g, 0 from generate_series(1, 10) g`)
			if err := pool.QueryRow(t.Context(), `select last_value from cdc.change_log_pos_seq`).Scan(&backup); err != nil {
				t.Fatal(err)
			}
			exec(t, pool, `insert into t select g, 0 from generate_series(11, 30) g`)
			eventually(t, "30 rows", func() bool { return messages(t, mq) == 30 })
			stop()
			// The other epoch refuses a save that the server got right before the stop.
			exec(t, pool, fmt.Sprintf(`alter table t disable trigger cdc_capture; delete from t where id > 10; alter table t enable trigger cdc_capture;
				delete from cdc.change_log; update cdc.offsets set pos = %[1]d, epoch = 100; select setval('cdc.change_log_pos_seq', %[1]d + %[2]d)`, backup, c.skipped))
			exec(t, pool, fmt.Sprintf(`insert into t select g, 1 from generate_series(101, 100 + %d) g; delete from t where id = 5`, c.rows))
			old := changes(t, mq)[29].Source.LSN
			start(t, pool, mq, "public.t")
			eventually(t, "every change above the old positions", func() bool {
				if messages(t, mq) < uint64(30+10+c.rows) {
					return false
				}
				found := map[string]bool{}
				for _, c := range changes(t, mq)[30:] {
					if c.Source.LSN <= old {
						t.Fatalf("position %d is not above %d", c.Source.LSN, old)
					}
					found[string(c.After)] = true
				}
				return len(found) == 9+c.rows+1 && found["null"] // the delete has no values after it
			})
			// Nothing left to repair, or every new leader would copy the tables again.
			all := changes(t, mq)
			if yes, err := (&triggerLog{pool: pool}).Knows(t.Context(), all[len(all)-1]); !yes || err != nil {
				t.Fatal(yes, err)
			}
			if most := 30 + 10 + 2*c.rows; len(all) > most {
				t.Fatalf("%d messages, more than one copy", len(all))
			}
		})
	}
}

// A new queue that takes nothing, as when the disk of the broker is full, must
// not put one more copy of the tables in the log with every attempt.
func TestNewQueueWithoutSpace(t *testing.T) {
	testkit.NATS(t)
	pool, mq := database(t), queue(t)
	exec(t, pool, `insert into t values (1, 1), (2, 2)`)
	stop := start(t, pool, mq, "public.t")
	eventually(t, "first copy", func() bool { return messages(t, mq) == 2 })
	stop()
	if err := mq.JS.DeleteStream(t.Context(), stream); err != nil {
		t.Fatal(err)
	}
	small := jetstream.StreamConfig{Name: stream, Subjects: []string{"cdc.>"}, MaxBytes: 1, Discard: jetstream.DiscardNew}
	if _, err := mq.JS.CreateStream(t.Context(), small); err != nil {
		t.Fatal(err)
	}
	start(t, pool, mq, "public.t")
	before := mq.NC.Stats().OutMsgs
	eventually(t, "many attempts", func() bool { return mq.NC.Stats().OutMsgs > before+30 })
	var rows int
	if err := pool.QueryRow(t.Context(), `select count(*) from cdc.change_log`).Scan(&rows); err != nil || rows != 2 {
		t.Fatalf("%d rows wait in the log: %v", rows, err)
	}
	small.MaxBytes = 1 << 20
	if _, err := mq.JS.UpdateStream(t.Context(), small); err != nil {
		t.Fatal(err)
	}
	eventually(t, "second copy", func() bool { return messages(t, mq) == 2 })
}

// Only a new connection declares the streams, so the service has to end.
func TestDeletedStream(t *testing.T) {
	testkit.NATS(t)
	pool, mq := database(t), queue(t)
	exec(t, pool, `insert into t values (1, 1), (2, 2)`)
	stop := start(t, pool, mq, "public.t")
	eventually(t, "first copy", func() bool { return messages(t, mq) == 2 })
	stop()
	if err := mq.JS.DeleteStream(t.Context(), stream); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if err := replica(pool, mq, "public.t").run(ctx); !errors.Is(err, jetstream.ErrStreamNotFound) {
		t.Fatal(err)
	}
	mq.NC.Close()
	if err := replica(pool, mq, "public.t").run(ctx); !errors.Is(err, nats.ErrConnectionClosed) {
		t.Fatal(err)
	}
	mq = queue(t)
	start(t, pool, mq, "public.t")
	eventually(t, "second copy", func() bool { return messages(t, mq) == 2 })
}

// The capture of the good tables must not start: nobody would read their log.
func TestWrongTableEndsTheService(t *testing.T) {
	testkit.Postgres(t)
	pool, err := pgxx.Open(t.Context(), "test")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := migrate.Up(t.Context(), pool, db.Migrations); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CDC_TABLES", " payments.payments, payments.typo,")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if err := run(ctx, nil); err == nil || err.Error() != "CDC_TABLES: payments.typo: no such table with a primary key" {
		t.Fatal(err)
	}
	var triggers int
	if err := pool.QueryRow(t.Context(), `select count(*) from pg_trigger where tgname like 'cdc%'`).Scan(&triggers); err != nil || triggers != 0 {
		t.Fatal(triggers, err)
	}
	t.Setenv("CDC_TABLES", " payments.payments, payments.transitions,")
	if tables, err := configured(t.Context(), pool); err != nil || len(tables) != 2 {
		t.Fatal(tables, err)
	}
}

func TestWaitingAtAHole(t *testing.T) {
	pool := database(t)
	exec(t, pool, `select cdc.attach('public', 't')`)
	src, open := &triggerLog{pool: pool}, begin(t, pool)
	defer func() { _ = open.Rollback(context.WithoutCancel(t.Context())) }() // or a failure would wait for it
	exec(t, open, `insert into t values (1, 1)`)
	exec(t, pool, `insert into t values (2, 2)`)
	read := func(after int64, count int, waits bool) int64 {
		t.Helper()
		records, next, waiting, err := src.Read(t.Context(), after, 10)
		if err != nil || len(records) != count || waiting != waits {
			t.Fatal(len(records), waiting, err)
		}
		return next
	}
	pos := read(0, 0, true)
	end(t, open.Commit(t.Context()))
	pos = read(pos, 2, false)
	read(pos, 0, false)
}

type counter struct{ atomic.Int64 }

func (c *counter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	c.Add(1)
	return ctx
}
func (*counter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// In the browser all services share one session of the database.
func TestIdleReplicaIsQuiet(t *testing.T) {
	testkit.NATS(t)
	cfg, mq := database(t).Config(), queue(t)
	var statements counter
	cfg.ConnConfig.Tracer = &statements
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	r := replica(pool, mq, "public.t")
	r.ttl, r.idle = 5*time.Second, 20*time.Millisecond
	defer launch(t, r)()
	eventually(t, "a leader", func() bool { return r.status.Load().Leader })
	before := statements.Load()
	time.Sleep(500 * time.Millisecond)
	if n := statements.Load() - before; n == 0 || n > 15 {
		t.Fatalf("%d statements in half a second with nothing to do", n)
	}
}

// The network forgets a connection to Postgres, and nobody hears about it.
func TestLostAnswer(t *testing.T) {
	before := patience
	t.Cleanup(func() { patience = before })
	patience = 300 * time.Millisecond
	testkit.NATS(t)
	direct, mq := database(t), queue(t)
	proxy := testkit.NewProxy(t, fmt.Sprintf("127.0.0.1:%d", direct.Config().ConnConfig.Port))
	pool, err := pgxpool.New(t.Context(), "postgres://postgres@"+proxy.Addr+"/postgres?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { proxy.Cut(); pool.Close() }()
	r := replica(pool, mq, "public.t")
	defer launch(t, r)()
	copiedAll(t, direct, 1)
	proxy.Lose(true)
	eventually(t, "an error", func() bool { return r.status.Load().Error != "" })
	proxy.Lose(false)
	exec(t, direct, `insert into t values (1, 1)`)
	eventually(t, "the change", func() bool { return messages(t, mq) == 1 })
}
