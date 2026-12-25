//go:build !js

package cdc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/testkit"
	"github.com/nats-io/nats.go/jetstream"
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

func TestWaitingAtAHole(t *testing.T) {
	pool := database(t)
	exec(t, pool, `select cdc.attach('public', 't')`)
	src, open := &triggerLog{pool: pool}, begin(t, pool)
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
