// Package traces keeps the traces worth keeping in a fixed amount of memory
// and derives the service map from all of them.
//
// Spans of one trace arrive from many services, in any order, and a message may
// wait in a queue between two of them. A trace is complete when it has been
// quiet for a moment and nothing announces more spans: every parent is there
// and every message sent to a queue that has consumers was picked up. A trace
// with such open ends waits longer, and no trace waits forever. Only then is it
// kept or dropped. Until then, and at any time by its identifier, it can be
// queried like any other.
package traces

import (
	"cmp"
	"container/list"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/model"
	"go.opentelemetry.io/otel/trace"
)

// Config of the store. Zero fields get defaults.
type Config struct {
	MaxBytes      int64
	MaxTraceBytes int64         // a single trace, for example an endless loop
	Quiet         time.Duration // without new spans, when nothing is open
	OpenWait      time.Duration // without new spans, when more are expected
	MaxAge        time.Duration // since the first span
	PerSecond     float64       // ordinary traces to keep
	SlowPerRoute  int
}

const (
	// entryCost is the memory of a trace besides its spans.
	entryCost = 512
	// backlinkCost is the memory to find a link from its other end.
	backlinkCost = 64
	// maxBacklinks is how many a trace shows. Nobody reads more.
	maxBacklinks = 100
)

type entry struct {
	id       trace.TraceID
	spans    []*model.Span
	byID     map[trace.SpanID]*model.Span
	children map[trace.SpanID][]*model.Span // waiting for their parent
	bytes    int64
	cut      int // spans refused because the trace is too large

	first, last time.Time // arrival
	errors      int
	sum         *Summary // nil after a change

	why   string // empty while the trace is open
	ratio float64
	pin   bool
	place *list.Element
}

// Store is safe for concurrent use.
type Store struct {
	cfg   Config
	now   func() time.Time
	Graph *Graph

	mu        sync.Mutex
	traces    map[trace.TraceID]*entry
	backlinks map[trace.TraceID][]backlink // by the trace a link points to
	services  map[string]map[*entry]struct{}
	open      *list.List            // oldest first
	kept      map[string]*list.List // by reason, oldest first
	openBytes int64
	keptBytes map[string]int64
	sampler   sampler
	// consumers tells which queue destinations have readers, so a trace knows
	// whether to wait for one.
	consumers map[string]time.Time
	// closed remembers what happened to traces that are gone, for the spans that
	// arrive late.
	closed forgetful
	stats  Stats
}

// Stats counts what happened since the start.
type Stats struct {
	Open, Kept int
	Bytes      int64
	Spans      int64            // accepted
	Decided    map[string]int64 // traces by reason, "dropped" included
	Evicted    map[string]int64 // kept traces removed later, by reason
	Discarded  map[string]int64 // spans by reason
}

// Reasons to discard a span.
const (
	DiscardLate     = "late"
	DiscardTooLarge = "trace_too_large"
	dropped         = "dropped"
)

var reasons = []string{Sampled, Linked, Exemplar, Slow, Error}

// New creates an empty store. A nil clock means time.Now.
func New(cfg Config, now func() time.Time) *Store {
	if now == nil {
		now = time.Now
	}
	cfg.MaxBytes = cmp.Or(cfg.MaxBytes, 24<<20)
	cfg.MaxTraceBytes = cmp.Or(cfg.MaxTraceBytes, cfg.MaxBytes/8)
	cfg.Quiet = cmp.Or(cfg.Quiet, 5*time.Second)
	cfg.OpenWait = cmp.Or(cfg.OpenWait, 30*time.Second)
	cfg.MaxAge = cmp.Or(cfg.MaxAge, 2*time.Minute)
	cfg.PerSecond = cmp.Or(cfg.PerSecond, 5)
	cfg.SlowPerRoute = cmp.Or(cfg.SlowPerRoute, 5)
	s := &Store{cfg: cfg, now: now, Graph: &Graph{now: now, edges: map[EdgeKey]*Edge{}}, traces: map[trace.TraceID]*entry{}, backlinks: map[trace.TraceID][]backlink{}, services: map[string]map[*entry]struct{}{},
		open: list.New(), kept: map[string]*list.List{}, keptBytes: map[string]int64{}, consumers: map[string]time.Time{},
		closed:  forgetful{known: map[trace.TraceID]struct{}{}},
		sampler: sampler{perSecond: cfg.PerSecond, slowest: cfg.SlowPerRoute, routes: map[string][]slowTrace{}},
		stats:   Stats{Decided: map[string]int64{}, Evicted: map[string]int64{}, Discarded: map[string]int64{}}}
	for _, r := range reasons {
		s.kept[r] = list.New()
	}
	return s
}

// Add stores finished spans and returns how many were discarded, by reason. A
// span that is already there is accepted without effect.
func (s *Store) Add(spans []*model.Span) map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	var discarded map[string]int
	for _, sp := range spans {
		if reason := s.add(sp, now); reason != "" {
			if discarded == nil {
				discarded = map[string]int{}
			}
			discarded[reason]++
			s.stats.Discarded[reason]++
		}
	}
	s.shrink(now)
	return discarded
}

func (s *Store) add(sp *model.Span, now time.Time) string {
	if sp.Kind == model.KindConsumer {
		if d := sp.Attributes.String("messaging.destination.name"); d != "" && (len(s.consumers) < maxEdges || !s.consumers[d].IsZero()) {
			s.consumers[d] = now
		}
	}
	e, size := s.traces[sp.TraceID], sp.Size()+int64(len(sp.Links))*backlinkCost
	if size > s.cfg.MaxTraceBytes {
		return DiscardTooLarge
	}
	if e == nil {
		// The rest of this trace was judged and is gone. An error still counts:
		// better its last spans than nothing.
		if s.closed.has(sp.TraceID) && !sp.Error {
			return DiscardLate
		}
		e = &entry{id: sp.TraceID, first: now, byID: map[trace.SpanID]*model.Span{}, children: map[trace.SpanID][]*model.Span{}, bytes: entryCost}
		e.place = s.open.PushBack(e)
		s.openBytes += entryCost
		s.traces[sp.TraceID] = e
	}
	if e.byID[sp.SpanID] != nil {
		return ""
	}
	if e.bytes+size > s.cfg.MaxTraceBytes {
		e.cut++
		e.sum = nil
		return DiscardTooLarge
	}
	e.spans = append(e.spans, sp)
	e.byID[sp.SpanID] = sp
	e.last, e.sum = now, nil
	s.grow(e, size)
	if s.services[sp.Service] == nil {
		s.services[sp.Service] = map[*entry]struct{}{}
	}
	s.services[sp.Service][e] = struct{}{}
	s.stats.Spans++

	s.connect(e, sp)
	for _, l := range sp.Links {
		if back := s.backlinks[l.TraceID]; l.TraceID != e.id && len(back) < maxBacklinks {
			s.backlinks[l.TraceID] = append(back, backlink{e, sp})
		}
	}
	if sp.Error {
		e.errors++
		if e.why != "" && e.why != Error {
			s.move(e, Error)
		}
	}
	return ""
}

// connect pairs a span with its parent and with children that came first.
func (s *Store) connect(e *entry, sp *model.Span) {
	s.Graph.database(sp)
	if sp.ParentID.IsValid() {
		if parent := e.byID[sp.ParentID]; parent != nil {
			s.Graph.pair(parent, sp)
		} else {
			e.children[sp.ParentID] = append(e.children[sp.ParentID], sp)
		}
	}
	for _, child := range e.children[sp.SpanID] {
		s.Graph.pair(sp, child)
	}
	delete(e.children, sp.SpanID)
}

func (s *Store) grow(e *entry, size int64) {
	e.bytes += size
	if e.why == "" {
		s.openBytes += size
	} else {
		s.keptBytes[e.why] += size
	}
}

// openEnds tells whether more spans are announced: a parent that did not
// arrive, or a message whose destination has readers and nobody read.
func (s *Store) openEnds(e *entry, now time.Time) bool {
	if len(e.children) > 0 {
		return true
	}
	read := map[trace.SpanID]bool{}
	for _, sp := range e.spans {
		if sp.Kind == model.KindConsumer {
			read[sp.ParentID] = true
		}
	}
	for _, sp := range e.spans {
		if sp.Kind != model.KindProducer || read[sp.SpanID] || sp.Error {
			continue
		}
		if seen, ok := s.consumers[sp.Attributes.String("messaging.destination.name")]; ok && now.Sub(seen) < slowWindow {
			return true
		}
	}
	return false
}

func (s *Store) complete(e *entry, now time.Time) bool {
	idle := now.Sub(e.last)
	switch {
	case idle < s.cfg.Quiet:
		return now.Sub(e.first) >= s.cfg.MaxAge
	case idle >= s.cfg.OpenWait || now.Sub(e.first) >= s.cfg.MaxAge:
		return true
	default:
		return !s.openEnds(e, now)
	}
}

// Maintain decides about the traces that became complete. The owner calls it
// about once a second.
func (s *Store) Maintain() {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	for el := s.open.Front(); el != nil; {
		e, next := el.Value.(*entry), el.Next()
		if s.complete(e, now) {
			s.decide(e, now)
		}
		el = next
	}
	s.sampler.prune(now)
	maps.DeleteFunc(s.consumers, func(_ string, seen time.Time) bool { return now.Sub(seen) >= slowWindow })
	s.shrink(now)
}

// Pin asks to keep traces that a metric uses as an example. It has no effect
// on a trace that was already judged.
func (s *Store) Pin(ids []trace.TraceID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range ids {
		if e := s.traces[id]; e != nil && e.why == "" {
			e.pin = true
		}
	}
}

func (s *Store) decide(e *entry, now time.Time) {
	answered := map[trace.SpanID]bool{}
	for _, sp := range e.spans {
		if sp.Kind == model.KindServer {
			answered[sp.ParentID] = true
		}
	}
	for _, sp := range e.spans {
		s.Graph.loose(sp, e.byID[sp.ParentID] != nil, answered[sp.SpanID])
	}

	sum := e.summary()
	slow, displaced := s.sampler.slow(e, sum.Service+" "+sum.Name, sum.Duration.Duration(), now)
	why := dropped
	switch {
	case e.errors > 0:
		why = Error
	case slow:
		why = Slow
	case e.pin:
		why = Exemplar
	case s.linked(e):
		why = Linked
	default:
		if e.ratio = s.sampler.ratio(now); keep(e.id, e.ratio) {
			why = Sampled
		}
	}
	s.stats.Decided[why]++
	if displaced != nil && displaced.why == Slow && s.traces[displaced.id] == displaced {
		displaced.ratio = 1 // it stays for certain, so it stands for no other
		s.move(displaced, Sampled)
	}
	if why == dropped {
		s.forget(e)
		return
	}
	s.move(e, why)
}

// linked tells whether e has links to a trace that can be opened. A batch in the
// lake is where many payments end, and there are few batches.
func (s *Store) linked(e *entry) bool {
	for _, sp := range e.spans {
		for _, l := range sp.Links {
			if l.TraceID != e.id && s.traces[l.TraceID] != nil {
				return true
			}
		}
	}
	return false
}

func (s *Store) detach(e *entry) {
	if e.why == "" {
		s.open.Remove(e.place)
		s.openBytes -= e.bytes
	} else {
		s.kept[e.why].Remove(e.place)
		s.keptBytes[e.why] -= e.bytes
	}
}

func (s *Store) move(e *entry, why string) {
	s.detach(e)
	e.why, e.sum = why, nil
	// Lists stay in order of age, so a trace that changes reason goes back to
	// its place. It is close to one of the ends almost always.
	l := s.kept[why]
	at := l.Back()
	for at != nil && at.Value.(*entry).first.After(e.first) {
		at = at.Prev()
	}
	if at == nil {
		e.place = l.PushFront(e)
	} else {
		e.place = l.InsertAfter(e, at)
	}
	s.keptBytes[why] += e.bytes
}

func (s *Store) forget(e *entry) {
	s.detach(e)
	delete(s.traces, e.id)
	for _, sp := range e.spans {
		if set := s.services[sp.Service]; set != nil {
			delete(set, e)
			if len(set) == 0 {
				delete(s.services, sp.Service)
			}
		}
		for _, l := range sp.Links {
			back := slices.DeleteFunc(s.backlinks[l.TraceID], func(b backlink) bool { return b.from == e })
			if len(back) == 0 {
				delete(s.backlinks, l.TraceID)
			} else {
				s.backlinks[l.TraceID] = back
			}
		}
	}
	s.closed.add(e.id)
	e.spans, e.byID, e.children = nil, nil, nil
}

func (s *Store) bytes() int64 {
	n := s.openBytes
	for _, b := range s.keptBytes {
		n += b
	}
	return n
}

// shrink respects the budget. Traces still open may take half of it; beyond
// that the oldest are judged with what they have. Then ordinary traces go
// before slow ones and slow ones before errors, but errors leave a quarter for
// the others: during an outage it helps to see what still works.
func (s *Store) shrink(now time.Time) {
	for s.openBytes > s.cfg.MaxBytes/2 {
		s.decide(s.open.Front().Value.(*entry), now)
	}
	for s.bytes() > s.cfg.MaxBytes {
		why := Error
		if s.keptBytes[Error] <= s.cfg.MaxBytes*3/4 {
			for _, r := range reasons {
				if s.kept[r].Len() > 0 {
					why = r
					break
				}
			}
		}
		if s.kept[why].Len() == 0 {
			return // everything left is open, which is under its own limit
		}
		s.stats.Evicted[why]++
		s.forget(s.kept[why].Front().Value.(*entry))
	}
}

// Stats returns a copy of the counters.
func (s *Store) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.stats
	out.Open, out.Kept, out.Bytes = s.open.Len(), len(s.traces)-s.open.Len(), s.bytes()
	out.Decided, out.Evicted, out.Discarded = clone(s.stats.Decided), clone(s.stats.Evicted), clone(s.stats.Discarded)
	return out
}

func clone(m map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// forgetful is a set of the most recent identifiers.
type forgetful struct {
	known map[trace.TraceID]struct{}
	ring  []trace.TraceID
	next  int
}

const maxClosed = 20_000

func (f *forgetful) has(id trace.TraceID) bool { _, ok := f.known[id]; return ok }

func (f *forgetful) add(id trace.TraceID) {
	if f.has(id) {
		return
	}
	if len(f.ring) < maxClosed {
		f.ring = append(f.ring, id)
	} else {
		delete(f.known, f.ring[f.next])
		f.ring[f.next] = id
		f.next = (f.next + 1) % maxClosed
	}
	f.known[id] = struct{}{}
}

// ServiceCount is how much of a trace belongs to one service.
type ServiceCount struct {
	Name  string `json:"name"`
	Spans int    `json:"spans"`
}

// Summary describes a trace in a list.
type Summary struct {
	TraceID  trace.TraceID  `json:"trace_id"`
	Service  string         `json:"service"` // of the first span
	Name     string         `json:"name"`
	Start    model.Millis   `json:"start_ms"`
	Duration model.Millis   `json:"duration_ms"`
	Spans    int            `json:"span_count"`
	Errors   int            `json:"error_count"`
	Services []ServiceCount `json:"services"`
	// State is "open" while more spans may come and "complete" after that.
	State string `json:"state"`
	// KeptBy says why the trace survived sampling, and SampleRatio which share
	// of the ordinary traces was kept at that moment.
	KeptBy      string  `json:"kept_by,omitempty"`
	SampleRatio float64 `json:"sample_ratio,omitempty"`
	// Partial: the first span is missing or some did not fit.
	Partial bool `json:"partial"`
}

// Trace is a whole trace.
type Trace struct {
	Summary
	List []*model.Span `json:"spans"`
	// LinkedFrom are spans of other traces with a link to this one. The links in
	// the other direction are in the spans.
	LinkedFrom []Backlink `json:"linked_from,omitempty"`
}

// Backlink is a link seen from its other end.
type Backlink struct {
	TraceID trace.TraceID `json:"trace_id"`
	SpanID  trace.SpanID  `json:"span_id"`
	Service string        `json:"service"`
	Name    string        `json:"name"`
	Start   model.Millis  `json:"start_ms"`
}

type backlink struct {
	from *entry
	span *model.Span
}

func (e *entry) summary() *Summary {
	if e.sum != nil {
		return e.sum
	}
	out := &Summary{TraceID: e.id, Spans: len(e.spans), Errors: e.errors, State: "open", KeptBy: e.why, Partial: e.cut > 0}
	if e.why != "" {
		out.State = "complete"
	}
	if e.why == Sampled {
		out.SampleRatio = e.ratio
	}
	var root *model.Span
	end := model.Millis(0)
	for _, sp := range e.spans {
		// The root names the trace. Without one, the earliest span does.
		better := root == nil || !sp.ParentID.IsValid() && root.ParentID.IsValid() ||
			sp.ParentID.IsValid() == root.ParentID.IsValid() && sp.Start < root.Start
		if better {
			root = sp
		}
		if out.Start == 0 || sp.Start < out.Start {
			out.Start = sp.Start
		}
		end = max(end, sp.End())
		i := slices.IndexFunc(out.Services, func(c ServiceCount) bool { return c.Name == sp.Service })
		if i < 0 {
			i = len(out.Services)
			out.Services = append(out.Services, ServiceCount{Name: sp.Service})
		}
		out.Services[i].Spans++
	}
	out.Service, out.Name, out.Duration = root.Service, root.Name, end-out.Start
	out.Partial = out.Partial || root.ParentID.IsValid()
	e.sum = out
	return out
}

// Get returns one trace, complete or not, with its spans in order of start.
func (s *Store) Get(id trace.TraceID) (Trace, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.traces[id]
	if e == nil {
		return Trace{}, false
	}
	out := Trace{Summary: *e.summary(), List: slices.Clone(e.spans)}
	slices.SortStableFunc(out.List, func(a, b *model.Span) int { return cmp.Compare(a.Start, b.Start) })
	for _, b := range s.backlinks[id] {
		out.LinkedFrom = append(out.LinkedFrom, Backlink{TraceID: b.span.TraceID, SpanID: b.span.SpanID, Service: b.span.Service, Name: b.span.Name, Start: b.span.Start})
	}
	return out, true
}

// Has tells whether a trace can be opened now.
func (s *Store) Has(id trace.TraceID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.traces[id] != nil
}

// Filter selects traces. Zero fields match everything.
type Filter struct {
	Service     string
	MinDuration time.Duration
	Error       *bool
	Limit       int
}

// Find returns the newest traces that match. The summaries never change: a
// trace that grows gets a new one.
func (s *Store) Find(f Filter) []*Summary {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []*Summary{}
	visit := func(e *entry) {
		if f.Error != nil && *f.Error != (e.errors > 0) {
			return
		}
		if sum := e.summary(); sum.Duration.Duration() >= f.MinDuration {
			out = append(out, sum)
		}
	}
	if f.Service != "" {
		for e := range s.services[f.Service] {
			visit(e)
		}
	} else {
		for _, e := range s.traces {
			visit(e)
		}
	}
	slices.SortFunc(out, func(a, b *Summary) int {
		return cmp.Or(cmp.Compare(b.Start, a.Start), slices.Compare(a.TraceID[:], b.TraceID[:]))
	})
	if f.Limit > 0 && len(out) > f.Limit {
		out = out[:f.Limit]
	}
	return out
}
