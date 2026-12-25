//go:build !js

package bronze

import (
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/cdc/event"
	"github.com/kevinbds/nivek-payments-cluster/internal/lake/iceberg"
	"github.com/kevinbds/nivek-payments-cluster/internal/lake/laketest"
	"github.com/kevinbds/nivek-payments-cluster/internal/lake/parquet"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"github.com/kevinbds/nivek-payments-cluster/internal/testkit"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func queue(t testing.TB) *natsx.Client {
	t.Helper()
	mq, err := natsx.Connect(t.Context(), "test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(mq.NC.Close)
	return mq
}

func catalog(url string) *iceberg.Catalog {
	return &iceberg.Catalog{S3: laketest.Client(url), Bucket: "lake"}
}

// newStream is a writer with connections and handles of its own, like a pod.
func newStream(t testing.TB, url string) *Stream {
	t.Helper()
	return &Stream{MQ: queue(t), Catalog: catalog(url), Rows: 500, Bytes: 4 << 20, Wait: 50 * time.Millisecond}
}

func start(t testing.TB, s *Stream) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); s.Run(ctx) }()
	stop = sync.OnceFunc(func() { cancel(); <-done })
	t.Cleanup(stop)
	return stop
}

func publish(t testing.TB, mq *natsx.Client, subject, id string, data []byte) {
	t.Helper()
	m := &nats.Msg{Subject: subject, Data: data, Header: nats.Header{jetstream.MsgIDHeader: {id}}}
	if _, err := mq.JS.PublishMsgAsync(m); err != nil {
		t.Fatal(err)
	}
}

func flush(t testing.TB, mq *natsx.Client) {
	t.Helper()
	select {
	case <-mq.JS.PublishAsyncComplete():
	case <-time.After(20 * time.Second):
		t.Fatal("the queue did not confirm")
	}
}

// change publishes one change of table payments.<table>.
func change(t testing.TB, mq *natsx.Client, table string, lsn int64, op, row string, fractional ...string) {
	t.Helper()
	c := event.Change{Op: op, After: json.RawMessage(row), TsMS: 1_760_000_000_000 + lsn,
		Source: event.Origin{Schema: "payments", Table: table, TxID: "700", LSN: lsn, Fractional: fractional}}
	if op == "d" {
		c.Before, c.After = c.After, nil
	}
	b, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	publish(t, mq, "cdc.payments."+table, fmt.Sprintf("cdc:%d", lsn), b)
}

func eventually(t testing.TB, what string, ok func() bool) {
	t.Helper()
	for limit := time.Now().Add(30 * time.Second); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(limit) {
			t.Fatal("timeout: " + what)
		}
	}
}

func state(t testing.TB, mq *natsx.Client) jetstream.StreamState {
	t.Helper()
	s, err := mq.JS.Stream(t.Context(), streamName)
	if err != nil {
		t.Fatal(err)
	}
	return s.CachedInfo().State
}

// drained tells if the writer committed everything and purged the stream
// down to the message it keeps.
func drained(t testing.TB, mq *natsx.Client) func() bool {
	return func() bool { s := state(t, mq); return s.Msgs == 1 && s.FirstSeq == s.LastSeq }
}

// longs counts how often each value of a column appears in a table.
func longs(t testing.TB, url, table, column string) map[int64]int {
	t.Helper()
	tb, err := catalog(url).Load(t.Context(), table)
	if err != nil {
		t.Fatal(err)
	}
	f, ok := tb.Metadata().Schema().Lookup(column)
	if !ok {
		t.Fatalf("no column %s in %s", column, table)
	}
	files, err := tb.Files(t.Context(), tb.Metadata().Current())
	if err != nil {
		t.Fatal(err)
	}
	got := map[int64]int{}
	for _, df := range files {
		in, err := tb.Open(t.Context(), df.Path)
		if err != nil {
			t.Fatal(err)
		}
		at := slices.IndexFunc(in.Columns, func(c parquet.Column) bool { return c.ID == f.ID })
		for g := range in.Groups {
			values, err := in.ReadGroup(g)
			if err != nil {
				t.Fatal(err)
			}
			if at >= 0 {
				for _, v := range values[at].Ints {
					got[v]++
				}
			}
		}
	}
	return got
}

func onceEach(t testing.TB, got map[int64]int, n int) {
	t.Helper()
	twice := 0
	for _, times := range got {
		if times > 1 {
			twice++
		}
	}
	if len(got) != n || twice > 0 {
		t.Fatalf("%d distinct changes, want %d; %d of them more than once", len(got), n, twice)
	}
}

// Two writers fight for the same tables over a store that refuses requests
// and loses answers, and are replaced all the time, as in a bad rollout. The
// stream never loses a message, so every change must be in the lake once.
func TestOverlappingWriters(t *testing.T) {
	testkit.NATS(t)
	var faulty atomic.Bool
	faulty.Store(true)
	url := laketest.Store(t, func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if faulty.Load() {
				switch rand.IntN(80) {
				case 0:
					http.Error(w, "no", http.StatusInternalServerError)
					return
				case 1: // applied, but the caller never learns it
					h.ServeHTTP(discard{http.Header{}}, r)
					panic(http.ErrAbortHandler)
				}
			}
			h.ServeHTTP(w, r)
		})
	})
	mq := queue(t)
	const n = 12_000
	published := make(chan struct{})
	go func() {
		defer close(published)
		for i := range n {
			change(t, mq, []string{"payments", "transitions"}[i%2], int64(i), "c", fmt.Sprintf(`{"id":%d}`, i))
			if i%300 == 0 {
				time.Sleep(20 * time.Millisecond) // spread over many batches
			}
		}
		flush(t, mq)
	}()
	stops := []func(){start(t, newStream(t, url)), start(t, newStream(t, url))}
	for range 6 {
		seen := state(t, mq).FirstSeq
		eventually(t, "progress", func() bool { return state(t, mq).FirstSeq > seen || drained(t, mq)() })
		stops[0]()
		stops = append(stops[1:], start(t, newStream(t, url)))
	}
	<-published
	eventually(t, "an empty stream", drained(t, mq))
	for _, stop := range stops {
		stop()
	}
	faulty.Store(false)
	got := longs(t, url, "bronze.payments_payments", "id")
	maps.Copy(got, longs(t, url, "bronze.payments_transitions", "id")) // even and odd ids
	onceEach(t, got, n)
}

type discard struct{ h http.Header }

func (d discard) Header() http.Header       { return d.h }
func (discard) Write(p []byte) (int, error) { return len(p), nil }
func (discard) WriteHeader(int)             {}

// A batch has rows for a table that does not exist yet, and the pod dies after
// it committed the other one. The position of the committed table must not
// hide the rows that are still missing.
func TestDeathBetweenTables(t *testing.T) {
	testkit.NATS(t)
	var refuse atomic.Bool
	refuse.Store(true)
	url := laketest.Store(t, func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if refuse.Load() && strings.Contains(r.URL.Path, "payments_late") {
				http.Error(w, "no", http.StatusForbidden)
				return
			}
			h.ServeHTTP(w, r)
		})
	})
	mq := queue(t)
	for i := range 100 {
		change(t, mq, []string{"payments", "late"}[i%2], int64(i), "c", fmt.Sprintf(`{"id":%d}`, i))
	}
	flush(t, mq)
	stop := start(t, newStream(t, url))
	eventually(t, "the first table", func() bool {
		tb, err := catalog(url).Load(t.Context(), "bronze.payments_payments")
		return err == nil && tb.Metadata().Current() != nil
	})
	stop()
	if n := state(t, mq).Msgs; n != 100 {
		t.Fatalf("%d messages left: purged before every table was committed", n)
	}
	refuse.Store(false)
	start(t, newStream(t, url))
	eventually(t, "an empty stream", drained(t, mq))
	got := longs(t, url, "bronze.payments_payments", "id")
	maps.Copy(got, longs(t, url, "bronze.payments_late", "id"))
	onceEach(t, got, 100)
}

// The position of an idle table names a message that was purged long ago.
func TestIdleTable(t *testing.T) {
	testkit.NATS(t)
	url, mq := laketest.Store(t, nil), queue(t)
	send := func(table string, from, to int) {
		for i := from; i < to; i++ {
			change(t, mq, table, int64(i), "c", fmt.Sprintf(`{"id":%d}`, i))
		}
		flush(t, mq)
		eventually(t, "an empty stream", drained(t, mq))
	}
	stop := start(t, newStream(t, url))
	send("idle", 0, 10)
	send("busy", 10, 300)
	send("busy", 300, 600)
	stop()
	start(t, newStream(t, url))
	send("idle", 600, 601)
	send("busy", 601, 602)
	got := longs(t, url, "bronze.payments_busy", "id")
	maps.Copy(got, longs(t, url, "bronze.payments_idle", "id"))
	onceEach(t, got, 602)
}

// A writer has messages in hand while another one commits them, goes on, and
// purges the message that would prove the position of an idle table.
func TestPurgedUnderAWriter(t *testing.T) {
	testkit.NATS(t)
	url, mq := laketest.Store(t, nil), queue(t)
	send := func(from, to int, table string) {
		for i := from; i < to; i++ {
			change(t, mq, table, int64(i), "c", fmt.Sprintf(`{"id":%d}`, i))
		}
		flush(t, mq)
	}
	send(0, 5, "idle")
	send(5, 10, "busy")
	slow, asked, release := newStream(t, url), make(chan struct{}), make(chan struct{})
	once := sync.OnceFunc(func() { close(asked) })
	slow.Catalog.S3.HTTP.Transport = hook(func(r *http.Request) (*http.Response, error) {
		once() // the first thing it does with a batch is to look at the tables
		<-release
		return http.DefaultTransport.RoundTrip(r)
	})
	stopSlow := start(t, slow)
	<-asked
	start(t, newStream(t, url))
	eventually(t, "the other writer", drained(t, mq))
	send(10, 12, "busy")
	eventually(t, "the other writer again", drained(t, mq))
	close(release)
	stopSlow() // finishes its batch
	got := longs(t, url, "bronze.payments_busy", "id")
	maps.Copy(got, longs(t, url, "bronze.payments_idle", "id"))
	onceEach(t, got, 12)
}

// Two writers hold the same batch and each wins one of its tables, so both
// drop it. Everything is in the lake then, and somebody still has to purge,
// even if no other change ever comes.
func TestEachWriterWinsATable(t *testing.T) {
	testkit.NATS(t)
	url, mq := laketest.Store(t, nil), queue(t)
	send := func(from, to int) {
		for i := from; i < to; i++ {
			change(t, mq, []string{"a", "b"}[i%2], int64(i), "c", fmt.Sprintf(`{"id":%d}`, i))
		}
		flush(t, mq)
	}
	stop := start(t, newStream(t, url))
	send(0, 10) // creates the tables
	eventually(t, "the tables", drained(t, mq))
	stop()

	var arrived, conflicts atomic.Int32
	all, won := make(chan struct{}), map[string]chan struct{}{"a": make(chan struct{}), "b": make(chan struct{})}
	writer := func(wins string) {
		var seen sync.Map
		s := newStream(t, url)
		s.Wait = 300 * time.Millisecond // the same batch for both
		s.Catalog.S3.HTTP.Transport = hook(func(r *http.Request) (*http.Response, error) {
			if r.Method != http.MethodPut || !strings.HasSuffix(r.URL.Path, "version-hint.text") {
				return http.DefaultTransport.RoundTrip(r)
			}
			table := "a"
			if strings.Contains(r.URL.Path, "payments_b/") {
				table = "b"
			}
			if _, again := seen.LoadOrStore(table, true); again {
				return http.DefaultTransport.RoundTrip(r)
			}
			if arrived.Add(1) == 4 {
				close(all)
			}
			<-all
			if table != wins {
				<-won[table]
			}
			res, err := http.DefaultTransport.RoundTrip(r)
			if table == wins {
				close(won[table])
			} else if err == nil && res.StatusCode == http.StatusPreconditionFailed {
				conflicts.Add(1)
			}
			return res, err
		})
		start(t, s)
	}
	send(10, 30)
	writer("a")
	writer("b")
	eventually(t, "both conflicts", func() bool { return conflicts.Load() == 2 })
	eventually(t, "an empty stream", drained(t, mq))
	got := longs(t, url, "bronze.payments_a", "id")
	maps.Copy(got, longs(t, url, "bronze.payments_b", "id"))
	onceEach(t, got, 30)
}

type hook func(*http.Request) (*http.Response, error)

func (h hook) RoundTrip(r *http.Request) (*http.Response, error) { return h(r) }

func recreate(t testing.TB, mq *natsx.Client) {
	t.Helper()
	if err := mq.JS.DeleteStream(t.Context(), streamName); err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(natsx.Streams, func(c jetstream.StreamConfig) bool { return c.Name == streamName })
	if _, err := mq.JS.CreateStream(t.Context(), natsx.Streams[i]); err != nil {
		t.Fatal(err)
	}
}

// The queue lost its volume and counts from 1 again. By the time the writer
// looks, the new stream is already longer than the old one, so the sequence
// it stored exists and names another message.
func TestStreamCreatedAgain(t *testing.T) {
	testkit.NATS(t)
	url, mq := laketest.Store(t, nil), queue(t)
	stop := start(t, newStream(t, url))
	for i := range 50 {
		change(t, mq, "payments", int64(i), "c", fmt.Sprintf(`{"id":%d}`, i))
	}
	flush(t, mq)
	eventually(t, "an empty stream", drained(t, mq))
	stop()
	recreate(t, mq)
	for i := 50; i < 130; i++ {
		change(t, mq, "payments", int64(i), "c", fmt.Sprintf(`{"id":%d}`, i))
	}
	flush(t, mq)
	start(t, newStream(t, url))
	eventually(t, "an empty stream", drained(t, mq))
	onceEach(t, longs(t, url, "bronze.payments_payments", "id"), 130)
	// And once more under a writer that is running.
	recreate(t, mq)
	for i := 130; i < 150; i++ {
		change(t, mq, "payments", int64(i), "c", fmt.Sprintf(`{"id":%d}`, i))
	}
	flush(t, mq)
	eventually(t, "an empty stream", drained(t, mq))
	onceEach(t, longs(t, url, "bronze.payments_payments", "id"), 150)
}

// The same while the writer has a batch in hand. The purge after its commit
// must not hit the messages that have the numbers of that batch now.
func TestStreamCreatedAgainDuringABatch(t *testing.T) {
	testkit.NATS(t)
	url, mq := laketest.Store(t, nil), queue(t)
	send := func(from, to int) {
		for i := from; i < to; i++ {
			change(t, mq, "payments", int64(i), "c", fmt.Sprintf(`{"id":%d}`, i))
		}
		flush(t, mq)
	}
	send(0, 50)
	s, asked, release := newStream(t, url), make(chan struct{}), make(chan struct{})
	once := sync.OnceFunc(func() { close(asked) })
	s.Catalog.S3.HTTP.Transport = hook(func(r *http.Request) (*http.Response, error) {
		once()
		<-release
		return http.DefaultTransport.RoundTrip(r)
	})
	start(t, s)
	<-asked
	recreate(t, mq)
	send(50, 120)
	close(release)
	eventually(t, "an empty stream", drained(t, mq))
	onceEach(t, longs(t, url, "bronze.payments_payments", "id"), 120)
}

// Somebody empties the bucket. The writer goes on with what comes next.
func TestTableDisappears(t *testing.T) {
	testkit.NATS(t)
	url, mq := laketest.Store(t, nil), queue(t)
	s := newStream(t, url)
	start(t, s)
	change(t, mq, "payments", 1, "c", `{"id":1}`)
	flush(t, mq)
	eventually(t, "the first commit", func() bool { return s.Committed.Load() == 1 })
	for o, err := range s.Catalog.S3.List(t.Context(), "lake", "", "") {
		if err == nil {
			err = s.Catalog.S3.Delete(t.Context(), "lake", o.Key)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	change(t, mq, "payments", 2, "c", `{"id":2}`)
	flush(t, mq)
	// The stream still has the first change, because it keeps the last one.
	eventually(t, "the second table", func() bool { return s.Committed.Load() == 3 })
	onceEach(t, longs(t, url, "bronze.payments_payments", "id"), 2)
}

// rowOf puts changes with these rows into a block and returns the last one as
// it would be stored. The column "decimal" is one with fractions.
func rowOf(t *testing.T, rows ...string) (row map[string]any, rescued map[string]json.RawMessage) {
	t.Helper()
	b := newBlock(iceberg.Schema{}, nil)
	for _, r := range rows {
		b.addChange(message{Change: event.Change{Op: "c", After: json.RawMessage(r), Source: event.Origin{Fractional: []string{"decimal"}}}})
		b.end()
	}
	row = map[string]any{}
	for _, c := range b.cols {
		switch v := c.values; {
		case !v.Defined[b.rows-1]:
		case v.Type == parquet.String:
			start := uint32(0)
			if n := len(v.Ends); n > 1 {
				start = v.Ends[n-2]
			}
			row[c.name] = string(v.Text[start:])
		case v.Type == parquet.Double:
			row[c.name] = v.Floats[len(v.Floats)-1]
		default:
			row[c.name] = v.Ints[len(v.Ints)-1]
		}
	}
	if text, ok := row["_rescued"].(string); ok {
		if err := json.Unmarshal([]byte(text), &rescued); err != nil {
			t.Fatal(err)
		}
	}
	return row, rescued
}

// A row has more names than a table may have columns. Every value is in its
// column or in _rescued.
func TestTooManyColumns(t *testing.T) {
	want := map[string]int{}
	for i := range 600 {
		want[fmt.Sprintf("c%d", i)] = i
	}
	text, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	row, rescued := rowOf(t, string(text))
	if len(rescued) < 100 {
		t.Errorf("%d values were rescued", len(rescued))
	}
	for name, v := range want {
		if row[name] != int64(v) && string(rescued[name]) != fmt.Sprint(v) {
			t.Errorf("%s is lost", name)
		}
	}
}

// A double that cannot hold all digits of a number does not get it.
func TestDigits(t *testing.T) {
	for _, number := range []string{"0", "0.00", "-0.1", "0.30000000000000004", "1e22", "123456789012345.6",
		"9007199254740992", "9223372036854775808", "100.0000000000000000000", "2.2250738585072014e-308"} {
		row, rescued := rowOf(t, `{"decimal":`+number+`}`)
		if want, _ := strconv.ParseFloat(number, 64); row["decimal"] != want || rescued != nil {
			t.Errorf("%s: stored %v, rescued %s", number, row["decimal"], rescued)
		}
	}
	for range 20_000 { // the text that a database gives for a double
		f := math.Float64frombits(rand.Uint64())
		if text := strconv.FormatFloat(f, 'g', -1, 64); !math.IsNaN(f) && !math.IsInf(f, 0) && !exact([]byte(text), f) {
			t.Errorf("%s is not exact", text)
		}
	}
	for _, number := range []string{"12345678901234567.89", "1234567890123456.7", "9007199254740993", "-9223372036854775809", "0.1234567890123456789", "1e-400", "1e400"} {
		row, rescued := rowOf(t, `{"decimal":`+number+`}`)
		if string(rescued["decimal"]) != number || row["decimal"] != nil {
			t.Errorf("%s: stored %v, rescued %s", number, row["decimal"], rescued)
		}
	}
	long := newBlock(iceberg.Schema{Fields: []iceberg.Field{{Name: "n", Type: parquet.Long}}}, nil)
	if err := long.json("n", jsontext.Value("1.0")); err != nil {
		t.Error(err)
	}
	if err := long.json("n", jsontext.Value("1.00000000000000000001")); err == nil {
		t.Error("a column of integers took a fraction that a double does not show")
	}
	// Integers become doubles with the first fraction, unless they are too long.
	if row, rescued := rowOf(t, `{"n":9007199254740992}`, `{"n":0.5}`); row["n"] != 0.5 || rescued != nil {
		t.Errorf("stored %v, rescued %s", row["n"], rescued)
	}
	if row, rescued := rowOf(t, `{"n":9007199254740993}`, `{"n":0.5}`); row["n"] != nil || string(rescued["n"]) != "0.5" {
		t.Errorf("stored %v, rescued %s", row["n"], rescued)
	}
	if row, rescued := rowOf(t, `{"n":1}`, `{"n":4503599627370497.4}`, `{"n":0}`); row["n"] != 0.0 || rescued != nil {
		t.Errorf("stored %v, rescued %s", row["n"], rescued)
	}
}

// Columns appear, values stop fitting, and messages are garbage. An
// independent reader checks where everything went.
func TestShapes(t *testing.T) {
	testkit.NATS(t)
	url, mq := laketest.Store(t, nil), queue(t)
	s := newStream(t, url)
	s.Rows = 4
	start(t, s)
	rows := []string{
		`{"id":0,"name":"a\u00e7\"\n","score":1,"ok":true,"none":null}`,
		`{"id":1,"score":0.25,"tags":["x",{"y":1}]}`,
		`{"id":2,"score":2,"ratio":3,"half":1}`,
		`{"id":3,"half":1.5}`,
		`{"id":4,"ok":"yes","ratio":0.5,"_op":"mine","late":"2025-01-01"}`,
		`{"id":5,"big":123456789012345678901234567890}`,
		`{"id":1.0}`,
	}
	for i, r := range rows {
		if i == 4 {
			flush(t, mq)
			eventually(t, "the first shape", drained(t, mq))
			publish(t, mq, "cdc.payments.payments", "bad:1", []byte(`{"op":`))
			publish(t, mq, "cdc.payments.payments", "bad:2", []byte(`{"op":"c","after":[1],"source":{"schema":"payments","table":"payments"}}`))
			publish(t, mq, "cdc.payments.other", "bad:3", []byte(`{"op":"c","after":{},"source":{"schema":"payments","table":"payments"}}`))
		}
		change(t, mq, "payments", int64(i), []string{"c", "u", "r", "d"}[i%4], r, "score")
	}
	flush(t, mq)
	eventually(t, "an empty stream", drained(t, mq))
	var got struct {
		Types map[string]string
		Rows  []map[string]any
	}
	laketest.Python(t, url, `
t = table('bronze.payments_payments')
rows = sorted(t.scan().to_arrow().to_pylist(), key=lambda r: r['_lsn'])
out({'Types': {f.name: str(f.field_type) for f in t.schema().fields}, 'Rows': rows})
`, &got)
	want := map[string]string{"id": "long", "name": "string", "score": "double", "ok": "boolean", "tags": "string", "ratio": "long",
		"half": "double", "late": "string", "big": "string", "_ts": "timestamptz", "_op": "string", "_lsn": "long", "_txid": "long", "_seq": "long", "_rescued": "string"}
	if !maps.Equal(got.Types, want) {
		t.Errorf("types %v, want %v", got.Types, want)
	}
	if len(got.Rows) != len(rows) {
		t.Fatal(got.Rows)
	}
	check := func(row int, column string, want any) {
		t.Helper()
		if v := got.Rows[row][column]; fmt.Sprint(v) != fmt.Sprint(want) {
			t.Errorf("row %d: %s is %v, want %v", row, column, v, want)
		}
	}
	check(0, "name", "a\u00e7\"\n")
	check(0, "score", 1)
	check(1, "score", 0.25)
	check(1, "tags", `["x",{"y":1}]`)
	check(2, "half", 1)
	check(3, "_op", "d")
	check(3, "half", 1.5)
	check(3, "_rescued", nil)
	check(4, "ok", nil)
	check(4, "_rescued", `{"_op":"mine","ok":"yes","ratio":0.5}`)
	check(5, "big", "123456789012345678901234567890")
	check(6, "id", 1)

	dlq, err := mq.JS.Stream(t.Context(), "DLQ")
	if err != nil {
		t.Fatal(err)
	}
	if n := dlq.CachedInfo().State.Msgs; n != 3 {
		t.Fatalf("%d dead letters, want 3", n)
	}
	m, err := dlq.GetMsg(t.Context(), 1)
	if err != nil || m.Subject != "dlq.lake-bronze.cdc.payments.payments" || string(m.Data) != `{"op":` || !strings.Contains(m.Header.Get(natsx.HeaderDeadReason), "JSON") {
		t.Fatalf("%+v %v", m, err)
	}
}

// recorder is set once, because a tracer in a package variable stays with the
// first provider of the process.
var recorder = sync.OnceValue(func() *tracetest.SpanRecorder {
	spans := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	return spans
})

// The commit leads to the requests whose changes it stores.
func TestLinks(t *testing.T) {
	testkit.NATS(t)
	spans := recorder()
	spans.Reset()
	url, mq := laketest.Store(t, nil), queue(t)
	for i, parent := range []string{"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203332-01", "00-1bf7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", ""} {
		m := &nats.Msg{Subject: "cdc.payments.payments", Header: nats.Header{jetstream.MsgIDHeader: {fmt.Sprint("cdc:", i)}, "traceparent": {parent}},
			Data: fmt.Appendf(nil, `{"op":"c","after":{"id":%d},"source":{"schema":"payments","table":"payments","txid":"1","lsn":%d},"ts_ms":1760000000000}`, i, i)}
		if _, err := mq.JS.PublishMsg(t.Context(), m); err != nil {
			t.Fatal(err)
		}
	}
	stop := start(t, newStream(t, url))
	eventually(t, "an empty stream", drained(t, mq))
	stop()
	var linked []string
	for _, s := range spans.Ended() {
		if s.Name() == "commit bronze.payments_payments" {
			for _, l := range s.Links() {
				linked = append(linked, l.SpanContext.TraceID().String()[:4])
			}
		}
	}
	if !slices.Equal(linked, []string{"0af7", "1bf7"}) {
		t.Fatalf("links to %v", linked)
	}
}

// The wait grows only while the stream is busy, and never makes a stop slow.
func TestBatchWait(t *testing.T) {
	s := &Stream{Wait: time.Second, MaxWait: 5 * time.Second}
	wait := s.Wait
	for i, step := range []struct {
		messages int
		want     time.Duration
	}{{15, 1}, {60, 2}, {120, 4}, {200, 5}, {300, 5}, {15, 1}, {60, 2}} {
		if wait = s.waitAfter(step.messages, wait); wait != step.want*time.Second {
			t.Errorf("step %d: %d messages give %v, want %v", i, step.messages, wait, step.want*time.Second)
		}
	}
	if fixed := (&Stream{Wait: time.Second}).waitAfter(1000, time.Second); fixed != time.Second {
		t.Errorf("without MaxWait it is %v", fixed)
	}

	testkit.NATS(t)
	url, mq := laketest.Store(t, nil), queue(t)
	slow := newStream(t, url)
	slow.Wait, slow.MaxWait = time.Hour, time.Hour
	stop := start(t, slow)
	change(t, mq, "payments", 1, "c", `{"id":1}`)
	flush(t, mq)
	eventually(t, "the message to be read", func() bool {
		st, err := mq.JS.Stream(t.Context(), streamName)
		if err != nil {
			t.Fatal(err)
		}
		for c := range st.ListConsumers(t.Context()).Info() {
			if strings.HasPrefix(c.Name, consumerName) && c.Delivered.Stream == 1 {
				return true
			}
		}
		return false
	})
	begun := time.Now()
	stop()
	if took := time.Since(begun); took > 5*time.Second {
		t.Errorf("it took %v to stop", took)
	}
	if slow.Committed.Load() != 1 {
		t.Error("a message that was received is not in the lake")
	}
}
