package traces

import (
	"cmp"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/model"
)

// Connection types of the service map. The first four are the ones the service
// graph connector of the OpenTelemetry Collector uses.
const (
	Request  = ""
	Queue    = "messaging_system"
	Database = "database"
	Virtual  = "virtual_node" // the callee sent no spans
	// Async is work continued by another service without a call or a message
	// between the two, such as an outbox row picked up later.
	Async = "async"
)

// User is the caller of requests that arrive without a parent.
const User = "user"

// maxEdges bounds the map: service names come from outside. A new edge takes the
// place of one that nobody used for slowWindow.
const maxEdges = 128

// Bounds of the latency histograms, in seconds.
var Bounds = []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60}

// EdgeKey identifies a connection between two services.
type EdgeKey struct {
	Caller, Callee string
	Type           string
	Destination    string // subject, when the connection is a queue
}

// Histogram counts durations by bucket of Bounds, plus one for the rest.
type Histogram struct {
	Count   uint64
	Sum     float64
	Buckets []uint64
}

func (h *Histogram) observe(d model.Millis) {
	if h.Buckets == nil {
		h.Buckets = make([]uint64, len(Bounds)+1)
	}
	s := max(d, 0).Duration().Seconds()
	h.Count++
	h.Sum += s
	h.Buckets[sort.SearchFloat64s(Bounds, s)]++
}

// Edge accumulates since the start, like any counter.
type Edge struct {
	EdgeKey
	Failed   uint64
	Duration Histogram // as the callee saw it
	Wait     Histogram // from sending to processing, only for queues
	used     time.Time
}

// Graph is the service map: who calls whom, how often, how well. Edges come
// from pairs of spans, so a message that waited in a queue still connects both
// sides.
type Graph struct {
	now   func() time.Time
	mu    sync.Mutex
	edges map[EdgeKey]*Edge
}

func (g *Graph) add(k EdgeKey, failed bool, d model.Millis, wait *model.Millis) {
	g.mu.Lock()
	defer g.mu.Unlock()
	e, now := g.edges[k], g.now()
	if e == nil {
		if len(g.edges) >= maxEdges && !g.forgetIdle(now) {
			return
		}
		e = &Edge{EdgeKey: k}
		g.edges[k] = e
	}
	e.used = now
	if failed {
		e.Failed++
	}
	e.Duration.observe(d)
	if wait != nil {
		e.Wait.observe(*wait)
	}
}

func (g *Graph) forgetIdle(now time.Time) bool {
	var idle *Edge
	for _, e := range g.edges {
		if idle == nil || e.used.Before(idle.used) {
			idle = e
		}
	}
	if now.Sub(idle.used) <= slowWindow {
		return false
	}
	delete(g.edges, idle.EdgeKey)
	return true
}

// Edges returns a copy, in a stable order.
func (g *Graph) Edges() []Edge {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make([]Edge, 0, len(g.edges))
	for _, e := range g.edges {
		c := *e
		c.Duration.Buckets, c.Wait.Buckets = slices.Clone(e.Duration.Buckets), slices.Clone(e.Wait.Buckets)
		out = append(out, c)
	}
	slices.SortFunc(out, func(a, b Edge) int {
		return cmp.Or(cmp.Compare(a.Caller, b.Caller), cmp.Compare(a.Callee, b.Callee), cmp.Compare(a.Type, b.Type), cmp.Compare(a.Destination, b.Destination))
	})
	return out
}

// pair records the connection between a span and its parent, once both arrived.
func (g *Graph) pair(parent, child *model.Span) {
	k := EdgeKey{Caller: parent.Service, Callee: child.Service}
	failed := child.Error
	switch {
	case child.Kind == model.KindConsumer:
		k.Type = Queue
		k.Destination = child.Attributes.String("messaging.destination.name")
		wait := child.Start - parent.Start
		g.add(k, failed, child.Duration, &wait)
		return
	case child.Kind == model.KindServer:
		// The caller may have given up while the callee was still fine.
		failed = failed || parent.Kind == model.KindClient && parent.Error
	case parent.Service != child.Service:
		k.Type = Async
	default:
		return
	}
	g.add(k, failed, child.Duration, nil)
}

// database records a call to a database, which sends no spans of its own.
func (g *Graph) database(s *model.Span) {
	if name := s.Attributes.String("db.system.name", "db.system"); name != "" && s.Kind == model.KindClient {
		g.add(EdgeKey{Caller: s.Service, Callee: name, Type: Database}, s.Error, s.Duration, nil)
	}
}

// loose records the spans of a complete trace whose other side never came: a
// request from outside, or a call to something without instrumentation.
func (g *Graph) loose(s *model.Span, hasParent, hasServer bool) {
	switch {
	case s.Kind == model.KindServer && !hasParent:
		g.add(EdgeKey{Caller: User, Callee: s.Service}, s.Error, s.Duration, nil)
	case s.Kind == model.KindClient && !hasServer && s.Attributes.String("db.system.name", "db.system") == "":
		if peer := s.Attributes.String("peer.service", "service.peer.name", "server.address"); peer != "" {
			g.add(EdgeKey{Caller: s.Service, Callee: peer, Type: Virtual}, s.Error, s.Duration, nil)
		}
	}
}
