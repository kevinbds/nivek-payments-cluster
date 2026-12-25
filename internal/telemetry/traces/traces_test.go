package traces

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/model"
	"go.opentelemetry.io/otel/trace"
)

var base = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

type lab struct {
	*Store
	now time.Time
	rnd *rand.Rand
}

func newLab(cfg Config) *lab {
	l := &lab{now: base, rnd: rand.New(rand.NewPCG(1, 2))}
	l.Store = New(cfg, func() time.Time { return l.now })
	return l
}

func (l *lab) wait(d time.Duration) {
	l.now = l.now.Add(d)
	l.Maintain()
}

func (l *lab) newID() (id trace.TraceID) {
	binary.BigEndian.PutUint64(id[:], l.rnd.Uint64()|1)
	binary.BigEndian.PutUint64(id[8:], l.rnd.Uint64())
	return id
}

func sid(n byte) trace.SpanID { return trace.SpanID{7: n} }

// span builds a span: id and parent are small numbers, 0 for no parent.
func span(id trace.TraceID, n, parent byte, service, kind, name string, startMS, tookMS int, attrs ...string) *model.Span {
	s := &model.Span{TraceID: id, SpanID: sid(n), ParentID: sid(parent), Service: service, Kind: kind, Name: name,
		Start: model.Millis(base.UnixNano() + int64(startMS)*1e6), Duration: model.Millis(int64(tookMS) * 1e6)}
	for i := 0; i < len(attrs); i += 2 {
		s.Attributes = append(s.Attributes, model.Attr{Key: attrs[i], Value: attrs[i+1]})
	}
	return s
}

const dest = "messaging.destination.name"

// payment is a request that crosses the outbox and the queue.
func payment(id trace.TraceID) []*model.Span {
	return []*model.Span{
		span(id, 1, 0, "payments-api", model.KindServer, "POST /payments", 0, 20),
		span(id, 2, 1, "payments-api", model.KindClient, "postgres insert", 5, 10, "db.system.name", "postgresql"),
		span(id, 3, 1, "outbox-relay", model.KindProducer, "publish payments.requested", 100, 5, dest, "payments.requested"),
		span(id, 4, 3, "antifraud", model.KindConsumer, "process payments.requested", 400, 50, dest, "payments.requested"),
	}
}

func failed(s *model.Span) *model.Span { s.Error = true; return s }

func ids(list []*Summary) (out []trace.TraceID) {
	for _, s := range list {
		out = append(out, s.TraceID)
	}
	return out
}

func TestSpansInAnyOrderGiveTheSameTraceAndMap(t *testing.T) {
	want := []Edge{}
	for n := range 24 {
		l := newLab(Config{})
		spans := payment(l.newID())
		// Every permutation of four spans, one request each.
		for i, k := 0, n; i < 4; i++ {
			j := i + k%(4-i)
			k /= 4 - i
			spans[i], spans[j] = spans[j], spans[i]
		}
		for _, s := range spans {
			l.Add([]*model.Span{s})
		}
		l.wait(10 * time.Second)
		got, ok := l.Get(spans[0].TraceID)
		if !ok || got.State != "complete" || got.Partial || got.Name != "POST /payments" || got.Service != "payments-api" ||
			got.Spans != 4 || got.Duration.Duration() != 450*time.Millisecond || len(got.Services) != 3 {
			t.Fatalf("order %d: %+v", n, got.Summary)
		}
		if !slices.IsSortedFunc(got.List, func(a, b *model.Span) int { return int(a.Start - b.Start) }) {
			t.Error("spans not in order of start")
		}
		edges := l.Graph.Edges()
		if n == 0 {
			want = edges
		} else if !reflect.DeepEqual(edges, want) {
			t.Fatalf("order %d changed the map:\n%+v\n%+v", n, edges, want)
		}
	}
	var keys []string
	for _, e := range want {
		keys = append(keys, fmt.Sprintf("%s>%s %s %s n=%d", e.Caller, e.Callee, e.Type, e.Destination, e.Duration.Count))
	}
	if expect := []string{
		"outbox-relay>antifraud messaging_system payments.requested n=1",
		"payments-api>outbox-relay async  n=1",
		"payments-api>postgresql database  n=1",
		"user>payments-api   n=1",
	}; !slices.Equal(keys, expect) {
		t.Errorf("edges:\n%q\nwant\n%q", keys, expect)
	}
	if w := want[0].Wait; w.Count != 1 || w.Sum != 0.3 {
		t.Errorf("queue wait: %+v", w)
	}
}

func TestTraceWaitsForTheQueue(t *testing.T) {
	l := newLab(Config{Quiet: 5 * time.Second, OpenWait: 30 * time.Second})
	// This one teaches that payments.requested has a reader.
	l.Add(payment(l.newID()))

	id := l.newID()
	spans := payment(id)
	l.Add(spans[:3])
	l.wait(20 * time.Second) // the consumer is behind
	if got, ok := l.Get(id); !ok || got.State != "open" {
		t.Fatalf("judged before the message was read: %+v", got.Summary)
	}
	l.Add(spans[3:])
	l.wait(4 * time.Second)
	if got, _ := l.Get(id); got.State != "open" {
		t.Error("judged before it was quiet")
	}
	l.wait(2 * time.Second)
	if got, _ := l.Get(id); got.State != "complete" || got.Spans != 4 {
		t.Errorf("%+v", got.Summary)
	}

	// Nobody ever read this subject, so there is nothing to wait for.
	id = l.newID()
	l.Add([]*model.Span{span(id, 1, 0, "outbox-relay", model.KindProducer, "publish", 0, 1, dest, "payments.settled")})
	l.wait(6 * time.Second)
	if got, _ := l.Get(id); got.State != "complete" {
		t.Error("waits for a reader that does not exist")
	}

	// A message that is never read does not hold the trace forever.
	id = l.newID()
	l.Add(payment(id)[:3])
	l.wait(31 * time.Second)
	if got, ok := l.Get(id); ok && got.State != "complete" {
		t.Error("still open")
	}
}

func TestMissingParentKeepsTraceOpen(t *testing.T) {
	l := newLab(Config{})
	id := l.newID()
	l.Add(payment(id)[1:2]) // the server span is still running
	l.wait(20 * time.Second)
	if got, _ := l.Get(id); got.State != "open" || !got.Partial {
		t.Errorf("%+v", got.Summary)
	}
}

func TestSamplingKeepsErrorsAndSlowest(t *testing.T) {
	l := newLab(Config{PerSecond: 0.5, SlowPerRoute: 3, MaxBytes: 64 << 20})
	var errors, slowest []trace.TraceID
	const total = 2_000
	for i := range total {
		id := l.newID()
		took := 10 + l.rnd.IntN(50)
		if i%500 == 250 {
			took = 5_000 + i
			slowest = append(slowest, id)
		}
		s := span(id, 1, 0, "api", model.KindServer, "GET /payments/{id}", 0, took)
		child := span(id, 2, 1, "worker", model.KindConsumer, "process", 0, 1)
		if i%100 == 7 {
			failed(child)
			errors = append(errors, id)
		}
		l.Add([]*model.Span{child, s})
		l.wait(50 * time.Millisecond) // 20 traces per second
	}
	l.wait(10 * time.Second)
	for _, id := range errors {
		if got, ok := l.Get(id); !ok || got.KeptBy != Error {
			t.Errorf("lost an error: %+v", got.Summary)
		}
	}
	for _, id := range slowest[len(slowest)-3:] {
		if got, ok := l.Get(id); !ok || got.KeptBy != Slow {
			t.Errorf("lost a slow one: %+v", got.Summary)
		}
	}
	st := l.Stats()
	// 100 seconds of traffic with half a trace per second to keep.
	if n := st.Decided[Sampled]; n < 25 || n > 100 {
		t.Errorf("sampled %d of %d, want about 50", n, total)
	}
	if sum := st.Decided[Sampled] + st.Decided[Slow] + st.Decided[Error] + st.Decided[dropped]; sum != total {
		t.Errorf("judged %d of %d", sum, total)
	}
	// The map counts every trace, also the dropped ones.
	for _, e := range l.Graph.Edges() {
		if e.Duration.Count != total {
			t.Errorf("%s>%s counted %d", e.Caller, e.Callee, e.Duration.Count)
		}
	}
}

// Whoever counts traces by their ratio must count this one once.
func TestTraceThatWasSlowIsKeptForCertain(t *testing.T) {
	l := newLab(Config{PerSecond: 0.001, SlowPerRoute: 1})
	var list []trace.TraceID
	for i := range 5 {
		id := l.newID()
		l.Add([]*model.Span{span(id, 1, 0, "api", model.KindServer, "GET /", 0, 100*(i+1))})
		l.wait(6 * time.Second)
		list = append(list, id)
	}
	for _, id := range list[:4] {
		if got, _ := l.Get(id); got.KeptBy != Sampled || got.SampleRatio != 1 {
			t.Errorf("kept by %q with ratio %v", got.KeptBy, got.SampleRatio)
		}
	}
	if got, _ := l.Get(list[4]); got.KeptBy != Slow || got.SampleRatio != 0 {
		t.Errorf("the slowest: kept by %q with ratio %v", got.KeptBy, got.SampleRatio)
	}
}

func TestLowTrafficKeepsEverything(t *testing.T) {
	l := newLab(Config{SlowPerRoute: 1})
	for range 60 {
		l.Add(payment(l.newID()))
		l.wait(time.Second)
	}
	l.wait(10 * time.Second)
	if st := l.Stats(); st.Kept != 60 {
		t.Errorf("%+v", st)
	}
}

func TestBudgetEvictsOrdinaryBeforeErrors(t *testing.T) {
	const budget = 256 << 10
	l := newLab(Config{MaxBytes: budget, SlowPerRoute: 2, PerSecond: 1e6})
	var errors []trace.TraceID
	for i := range 3_000 {
		id := l.newID()
		spans := payment(id)
		if i%60 == 0 {
			failed(spans[3])
			errors = append(errors, id)
		}
		l.Add(spans)
		if st := l.Stats(); st.Bytes > budget {
			t.Fatalf("%d bytes at trace %d", st.Bytes, i)
		}
		if i%10 == 0 {
			l.wait(time.Second)
		}
	}
	l.wait(10 * time.Second)
	for _, id := range errors {
		if !l.Has(id) {
			t.Error("an error was evicted while ordinary traces remained")
		}
	}
	st := l.Stats()
	if st.Evicted[Sampled] == 0 || st.Evicted[Error] != 0 || st.Evicted[Slow] != 0 {
		t.Errorf("%+v", st)
	}
	if n := len(l.Find(Filter{Service: "antifraud"})); n != st.Kept+st.Open {
		t.Errorf("index has %d traces, store %d", n, st.Kept+st.Open)
	}

	// In an outage everything fails, and the healthy traces must not vanish.
	for i := range 3_000 {
		l.Add([]*model.Span{failed(payment(l.newID())[0])})
		if i%10 == 0 {
			l.wait(time.Second)
		}
	}
	if yes := false; len(l.Find(Filter{Error: &yes})) == 0 {
		t.Error("errors took the whole budget")
	}
	if st = l.Stats(); st.Bytes > budget || st.Evicted[Error] == 0 {
		t.Errorf("%+v", st)
	}
}

func TestLateSpans(t *testing.T) {
	l := newLab(Config{PerSecond: 1e-9, SlowPerRoute: 1})
	l.Add([]*model.Span{span(l.newID(), 1, 0, "api", model.KindServer, "GET", 0, 1000)}) // takes the slow place
	id := l.newID()
	l.Add([]*model.Span{span(id, 1, 0, "api", model.KindServer, "GET", 0, 10)})
	l.wait(6 * time.Second)
	if l.Has(id) {
		t.Fatal("should have been dropped")
	}
	if d := l.Add([]*model.Span{span(id, 2, 1, "worker", model.KindInternal, "x", 0, 1)}); d[DiscardLate] != 1 {
		t.Errorf("%v", d)
	}
	l.Add([]*model.Span{failed(span(id, 3, 1, "worker", model.KindInternal, "x", 0, 1))})
	if got, ok := l.Get(id); !ok || got.Errors != 1 || !got.Partial {
		t.Errorf("a late error was lost: %+v", got.Summary)
	}

	// A kept trace grows, and an error that comes late changes why it is kept.
	id = l.newID()
	l.Add([]*model.Span{span(id, 1, 0, "api", model.KindServer, "GET", 0, 2000)})
	l.wait(6 * time.Second)
	l.Add([]*model.Span{failed(span(id, 2, 1, "worker", model.KindInternal, "x", 0, 1))})
	if got, _ := l.Get(id); got.Spans != 2 || got.KeptBy != Error {
		t.Errorf("%+v", got.Summary)
	}
}

func TestRepeatedBatchChangesNothing(t *testing.T) {
	l := newLab(Config{})
	spans := payment(l.newID())
	l.Add(spans)
	before, edges := l.Stats(), l.Graph.Edges()
	l.Add(spans)
	if after := l.Stats(); !reflect.DeepEqual(before, after) || !reflect.DeepEqual(edges, l.Graph.Edges()) {
		t.Errorf("%+v\n%+v", before, after)
	}
}

func TestEndlessTraceIsCut(t *testing.T) {
	l := newLab(Config{MaxBytes: 1 << 20, MaxTraceBytes: 64 << 10})
	id := l.newID()
	for i := range 10_000 {
		s := span(id, 1, 0, "loop", model.KindInternal, "again", i, 1)
		binary.BigEndian.PutUint64(s.SpanID[:], uint64(i+1))
		l.Add([]*model.Span{s})
	}
	st := l.Stats()
	if got, _ := l.Get(id); !got.Partial || st.Bytes > 64<<10 || st.Discarded[DiscardTooLarge] == 0 {
		t.Errorf("%+v %+v", got.Summary, st)
	}
	huge := span(l.newID(), 1, 0, "x", model.KindInternal, "x", 0, 1, "payload", string(make([]byte, 100<<10)))
	if d := l.Add([]*model.Span{huge}); d[DiscardTooLarge] != 1 {
		t.Errorf("%v", d)
	}
	l.wait(time.Hour)
}

func TestExemplarPinsTrace(t *testing.T) {
	l := newLab(Config{PerSecond: 1e-9, SlowPerRoute: 1})
	l.Add([]*model.Span{span(l.newID(), 1, 0, "api", model.KindServer, "GET", 0, 1000)})
	id, other := l.newID(), l.newID()
	l.Add([]*model.Span{span(id, 1, 0, "api", model.KindServer, "GET", 0, 10), span(other, 1, 0, "api", model.KindServer, "GET", 0, 10)})
	l.Pin([]trace.TraceID{id})
	l.wait(6 * time.Second)
	if got, ok := l.Get(id); !ok || got.KeptBy != Exemplar || l.Has(other) {
		t.Errorf("%+v", got.Summary)
	}
}

// A commit in the lake has links to the traces of its batch. From a payment one
// must find the commit, whatever came first.
func TestLinksWorkFromBothEnds(t *testing.T) {
	const budget = 256 << 10
	l := newLab(Config{MaxBytes: budget, PerSecond: 1e-9, SlowPerRoute: 1})
	l.Add([]*model.Span{span(l.newID(), 1, 0, "lake-writer", model.KindInternal, "commit", 0, 9000), span(l.newID(), 1, 0, "payments-api", model.KindServer, "POST", 0, 9000)})
	bad, gone, commit, alone := l.newID(), l.newID(), l.newID(), l.newID()
	c := span(commit, 1, 0, "lake-writer", model.KindInternal, "commit", 900, 10)
	c.Links = []model.Link{{TraceID: bad, SpanID: sid(1)}, {TraceID: gone, SpanID: sid(1)}, {TraceID: commit, SpanID: sid(1)}}
	lonely := span(alone, 1, 0, "lake-writer", model.KindInternal, "commit", 950, 10)
	lonely.Links = []model.Link{{TraceID: l.newID()}}
	l.Add([]*model.Span{c, c, lonely})
	l.Add([]*model.Span{failed(span(bad, 1, 0, "payments-api", model.KindServer, "POST", 0, 10)), span(gone, 1, 0, "payments-api", model.KindServer, "POST", 0, 10)})
	l.wait(6 * time.Second)

	got, ok := l.Get(bad)
	if !ok || len(got.LinkedFrom) != 1 || got.LinkedFrom[0].TraceID != commit || got.LinkedFrom[0].Service != "lake-writer" {
		t.Fatalf("%+v", got.LinkedFrom)
	}
	back, ok := l.Get(commit)
	if !ok || back.KeptBy != Linked || len(back.LinkedFrom) != 0 {
		t.Errorf("the commit was not kept for its links: %+v", back.Summary)
	}
	if l.Has(gone) || l.Has(alone) {
		t.Error("an ordinary trace, and a commit of traces nobody can open, were kept")
	}

	// Everything goes in the end, and takes its links with it.
	for i := 0; l.Has(commit) || l.Has(bad); i++ {
		pinned := l.newID()
		l.Add([]*model.Span{failed(payment(l.newID())[0]), payment(pinned)[0]})
		l.Pin([]trace.TraceID{pinned})
		if l.wait(time.Second); i > 10_000 {
			t.Fatal("never evicted")
		}
	}
	if len(l.backlinks) != 0 {
		t.Errorf("%d links to nowhere", len(l.backlinks))
	}
}

func TestFind(t *testing.T) {
	l := newLab(Config{})
	a, b, c := l.newID(), l.newID(), l.newID()
	l.Add([]*model.Span{
		span(a, 1, 0, "api", model.KindServer, "GET", 0, 10),
		failed(span(b, 1, 0, "api", model.KindServer, "GET", 100, 900)),
		span(c, 1, 0, "ledger", model.KindServer, "GET", 200, 500),
	})
	yes, no := true, false
	for _, tc := range []struct {
		f    Filter
		want []trace.TraceID
	}{
		{Filter{}, []trace.TraceID{c, b, a}},
		{Filter{Limit: 1}, []trace.TraceID{c}},
		{Filter{Service: "api"}, []trace.TraceID{b, a}},
		{Filter{Service: "nobody"}, nil},
		{Filter{Error: &yes}, []trace.TraceID{b}},
		{Filter{Error: &no}, []trace.TraceID{c, a}},
		{Filter{MinDuration: 500 * time.Millisecond}, []trace.TraceID{c, b}},
	} {
		if got := ids(l.Find(tc.f)); !slices.Equal(got, tc.want) {
			t.Errorf("%+v: %v", tc.f, got)
		}
	}
}

func TestGraphFailuresAndUninstrumentedPeers(t *testing.T) {
	l := newLab(Config{})
	id := l.newID()
	client := failed(span(id, 2, 1, "api", model.KindClient, "GET", 0, 50, "server.address", "ledger"))
	l.Add([]*model.Span{
		span(id, 1, 0, "api", model.KindInternal, "job", 0, 100),
		client, // gave up while the server was still working
		span(id, 3, 2, "ledger", model.KindServer, "GET", 0, 90),
		span(id, 4, 1, "api", model.KindClient, "PUT", 0, 5, "server.address", "object-store"),
	})
	l.wait(6 * time.Second)
	got := map[string]uint64{}
	for _, e := range l.Graph.Edges() {
		got[e.Caller+">"+e.Callee+" "+e.Type] = e.Failed
	}
	if want := map[string]uint64{"api>ledger ": 1, "api>object-store virtual_node": 0}; !reflect.DeepEqual(got, want) {
		t.Errorf("%v", got)
	}
}

// Names that nobody uses any more must not keep new ones away.
func TestIdleNamesLeaveRoom(t *testing.T) {
	l := newLab(Config{})
	message := func(consumer, subject string) trace.TraceID {
		id := l.newID()
		l.Add([]*model.Span{
			span(id, 1, 0, "api", model.KindProducer, "send", 0, 1, "messaging.destination.name", subject),
			span(id, 2, 1, consumer, model.KindConsumer, "process", 1, 1, "messaging.destination.name", subject)})
		return id
	}
	onMap := func(callee string) bool {
		return slices.ContainsFunc(l.Graph.Edges(), func(e Edge) bool { return e.Callee == callee })
	}
	for i := range maxEdges {
		l.wait(time.Second)
		message(fmt.Sprint("old", i), fmt.Sprint("subject", i))
	}
	if message("early", "new"); onMap("early") {
		t.Error("an edge that is still used lost its place")
	}
	l.wait(10 * time.Minute)
	message("old5", "subject5")
	message("ledger", "new")
	if n := len(l.Graph.Edges()); n != maxEdges || !onMap("ledger") || !onMap("old5") || onMap("old0") {
		t.Errorf("%d edges, new service on the map: %v", n, onMap("ledger"))
	}

	// The new subject has a reader, so a trace waits for it.
	id := l.newID()
	l.Add([]*model.Span{span(id, 1, 0, "api", model.KindProducer, "send", 0, 1, "messaging.destination.name", "new")})
	l.wait(10 * time.Second)
	if got, _ := l.Get(id); got.State != "open" {
		t.Error("judged before the reader of a new subject answered")
	}
}

func BenchmarkAdd(b *testing.B) {
	l := newLab(Config{MaxBytes: 24 << 20})
	b.ReportAllocs()
	n := 0
	for b.Loop() {
		l.Add(payment(l.newID()))
		if n++; n%100 == 0 {
			l.wait(time.Second)
		}
	}
	b.ReportMetric(float64(n*4)/b.Elapsed().Seconds(), "spans/s")
}

func BenchmarkFind(b *testing.B) {
	l := newLab(Config{MaxBytes: 24 << 20, PerSecond: 1e6})
	for i := range 20_000 {
		l.Add(payment(l.newID()))
		if i%100 == 0 {
			l.wait(time.Second)
		}
	}
	for b.Loop() {
		l.Find(Filter{Service: "antifraud", MinDuration: time.Millisecond, Limit: 50})
	}
	b.ReportMetric(float64(l.Stats().Kept), "traces")
}
