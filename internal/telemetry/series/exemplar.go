package series

import (
	"slices"
	"time"

	"github.com/prometheus/prometheus/model/exemplar"
	"github.com/prometheus/prometheus/model/labels"
	"go.opentelemetry.io/otel/trace"
)

const (
	exemplarsPerSeries = 4
	exemplarCost       = 40
	// pinEvery is how often one series may ask for a trace to be kept.
	pinEvery = time.Minute
)

// Exemplar is the trace behind one measurement. On a histogram bucket it
// leads from "slow" to a request that was slow.
type Exemplar struct {
	TraceID trace.TraceID
	SpanID  trace.SpanID
	T       int64
	Value   float64
	pinned  bool
}

// addExemplar reports whether the trace should be kept for this series.
func (s *Store) addExemplar(m *memSeries, e Exemplar) (pin bool) {
	if !e.TraceID.IsValid() || slices.ContainsFunc(m.exemplars, func(o Exemplar) bool { return o.SpanID == e.SpanID && o.T == e.T }) {
		return false
	}
	pin = !slices.ContainsFunc(m.exemplars, func(o Exemplar) bool { return o.pinned && e.T-o.T < pinEvery.Milliseconds() })
	e.pinned = pin
	if len(m.exemplars) < exemplarsPerSeries {
		m.exemplars = append(m.exemplars, e)
		s.bytes += exemplarCost
		return pin
	}
	// Replace the oldest, but keep the newest one whose trace was pinned: it is
	// the only one sure to lead somewhere.
	victim, guarded := -1, -1
	for i, o := range m.exemplars {
		if o.pinned && (guarded < 0 || o.T > m.exemplars[guarded].T) {
			guarded = i
		}
	}
	for i, o := range m.exemplars {
		if (pin || i != guarded) && (victim < 0 || o.T < m.exemplars[victim].T) {
			victim = i
		}
	}
	m.exemplars[victim] = e
	return pin
}

// Exemplars returns the exemplars of the series that match any of the
// selectors and pass keep, which tells whether a trace can still be opened.
func (s *Store) Exemplars(mint, maxt int64, keep func(trace.TraceID) bool, selectors ...[]*labels.Matcher) []exemplar.QueryResult {
	s.mu.RLock()
	found := map[*memSeries][]Exemplar{}
	for _, matchers := range selectors {
		for _, m := range s.match(matchers) {
			if len(m.exemplars) > 0 {
				found[m] = slices.Clone(m.exemplars)
			}
		}
	}
	s.mu.RUnlock()

	out := []exemplar.QueryResult{}
	for m, list := range found {
		slices.SortFunc(list, func(a, b Exemplar) int { return int(a.T - b.T) })
		r := exemplar.QueryResult{SeriesLabels: m.labels}
		for _, e := range list {
			if e.T >= mint && e.T <= maxt && keep(e.TraceID) {
				r.Exemplars = append(r.Exemplars, exemplar.Exemplar{Value: e.Value, Ts: e.T, HasTs: true,
					Labels: labels.FromStrings("trace_id", e.TraceID.String(), "span_id", e.SpanID.String())})
			}
		}
		if len(r.Exemplars) > 0 {
			out = append(out, r)
		}
	}
	slices.SortFunc(out, func(a, b exemplar.QueryResult) int { return labels.Compare(a.SeriesLabels, b.SeriesLabels) })
	return out
}
