package traces

import (
	"encoding/binary"
	"math"
	"slices"
	"time"

	"go.opentelemetry.io/otel/trace"
)

// Reasons to keep a trace, from the first to give way to the last.
const (
	Sampled  = "sampled"  // a share of the ordinary traces
	Linked   = "linked"   // it has links to traces that can be opened, like a batch
	Exemplar = "exemplar" // a metric points to it
	Slow     = "slow"     // among the slowest of its route
	Error    = "error"
)

const (
	rateWindow = 10 * time.Second
	slowWindow = 5 * time.Minute
	maxRoutes  = 256
	otherRoute = "(other)"
)

// sampler decides which complete traces are worth their memory.
type sampler struct {
	perSecond float64 // ordinary traces to keep
	slowest   int     // per route

	windowStart    time.Time
	current, prior int // ordinary traces seen in this window and the one before
	routes         map[string][]slowTrace
}

type slowTrace struct {
	entry *entry
	took  time.Duration
	at    time.Time
}

// ratio is the share of ordinary traces to keep. It is 1 while traffic is
// low: whoever sends a single payment wants to see its trace.
func (s *sampler) ratio(now time.Time) float64 {
	if age := now.Sub(s.windowStart); age >= rateWindow {
		s.prior = s.current
		if age >= 2*rateWindow {
			s.prior = 0
		}
		s.current, s.windowStart = 0, now
	}
	s.current++
	seen := float64(max(s.prior, s.current)) / rateWindow.Seconds()
	return min(1, s.perSecond/seen)
}

// keep is the same for every part of a trace: it only looks at the 56 bits of
// the identifier that W3C trace context defines as random.
func keep(id trace.TraceID, ratio float64) bool {
	random := binary.BigEndian.Uint64(id[8:]) & (1<<56 - 1)
	return float64(random) >= (1-ratio)*math.Exp2(56)
}

// slow reports whether the trace is among the slowest of its route in the last
// minutes, and which older one loses that place.
func (s *sampler) slow(e *entry, route string, took time.Duration, now time.Time) (yes bool, displaced *entry) {
	if s.routes[route] == nil && len(s.routes) >= maxRoutes {
		route = otherRoute
	}
	list := slices.DeleteFunc(s.routes[route], func(o slowTrace) bool { return now.Sub(o.at) > slowWindow })
	if len(list) >= s.slowest {
		last := len(list) - 1
		if took <= list[last].took {
			s.routes[route] = list
			return false, nil
		}
		displaced = list[last].entry
		list = list[:last]
	}
	i, _ := slices.BinarySearchFunc(list, took, func(o slowTrace, d time.Duration) int { return int(d - o.took) })
	s.routes[route] = slices.Insert(list, i, slowTrace{entry: e, took: took, at: now})
	return true, displaced
}

// prune forgets routes without recent traces, so their entries can be freed.
func (s *sampler) prune(now time.Time) {
	for route, list := range s.routes {
		list = slices.DeleteFunc(list, func(o slowTrace) bool { return now.Sub(o.at) > slowWindow })
		if len(list) == 0 {
			delete(s.routes, route)
		} else {
			s.routes[route] = list
		}
	}
}
