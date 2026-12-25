// Package series is the metric store: compressed samples in memory under a
// byte budget, written from OTLP and read by the Prometheus query engine.
package series

import (
	"cmp"
	"maps"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"go.opentelemetry.io/otel/trace"
)

const (
	samplesPerChunk = 120
	// seriesCost is what one series takes besides labels and full chunks: the
	// structure, its entries in the two maps and the chunk being written.
	// BenchmarkMemory compares the sum with the real heap.
	seriesCost = 896
	chunkCost  = 64
	ownSeries  = 2_000

	// A series that stops reporting goes stale after a few missed exports.
	missedExports = 5
	minStaleAfter = 15 * time.Second
	maxStaleAfter = 5 * time.Minute

	// Clocks differ between machines, but a sample far in the future would
	// block its series until that moment.
	maxAhead = 5 * time.Minute
)

// Limits bounds the store. Zero fields get the defaults of Normalize.
type Limits struct {
	MaxBytes           int64
	MaxSeries          int
	MaxSeriesPerMetric int
	Retention          time.Duration
}

// Kind says how a value relates to the ones before it.
type Kind uint8

// Kinds of samples.
const (
	Gauge   Kind = iota // any value
	Counter             // running total since a start
	Delta               // increase since the last report, summed up here
)

// Sample is one value of one series.
type Sample struct {
	Labels labels.Labels
	T      int64 // Unix milliseconds
	V      float64
	Kind   Kind
	// Start is when the counter was zero, or 0 when nobody knows. Previous is
	// the time of the last report of the same source. A counter that is new in
	// this report did not exist in that one, so it was zero then too. Without
	// that knowledge the first increments of a series would be invisible to
	// rate and increase, which need two samples.
	Start, Previous int64
	Exemplar        *Exemplar
}

const metricName = model.MetricNameLabel

// Reasons to refuse a sample.
const (
	ReasonOutOfOrder  = "out_of_order"
	ReasonTooOld      = "too_old"
	ReasonFuture      = "future"
	ReasonSeriesLimit = "series_limit"
	ReasonMetricLimit = "metric_series_limit"
	ReasonMemory      = "memory_limit"
)

type chunk struct {
	min, max int64
	data     *chunkenc.XOR2Chunk
}

type memSeries struct {
	labels labels.Labels
	name   string
	hash   uint64

	sealed   []chunk // full chunks, oldest first
	open     *chunkenc.XOR2Chunk
	app      chunkenc.Appender
	openMin  int64
	last     int64 // time of the newest sample
	interval int64 // time between the last two samples
	seen     time.Time
	total    float64 // of the reports of a Delta series
	stale    bool
	delta    bool

	exemplars []Exemplar
}

// Store holds every series. It is safe for concurrent use.
type Store struct {
	now func() time.Time

	mu     sync.RWMutex
	lim    Limits
	hashes map[uint64][]*memSeries
	names  map[string]map[*memSeries]struct{}
	count  int
	bytes  int64
	// Sealed chunks in the order they filled up, which is close to the age of
	// their samples. The oldest one goes first when space runs out.
	order fifo[*memSeries]
	// A counter that comes back after its data was refused or evicted must not
	// look as if it had started from zero. This is the last loss by metric name,
	// so one metric over its limit does not hide how the others start.
	lossAt map[string]int64

	refused      map[string]*refusal // by metric name
	refusedTotal int                 // series in all of them
	stats        Stats
	dest         []*memSeries // reused by reserve
}

// Stats counts what happened since the start.
type Stats struct {
	Series   int
	Bytes    int64
	Samples  int64            // accepted
	Evicted  int64            // samples removed to respect the budget
	Rejected map[string]int64 // samples by reason
	Refused  map[string]Refusals
}

// Refusals is what a metric lost because the store had no room for its series.
type Refusals struct {
	Series  int   // distinct ones, as far as they were counted
	Samples int64 // every time one of them came
}

type refusal struct {
	series  map[uint64]struct{}
	samples int64
}

// Counting refused series must not become the leak the limit prevents. What
// happens to a name beyond the limits counts for all the others.
const (
	maxRefused      = 20_000
	maxRefusedNames = 20
	maxLossNames    = 1_000
	otherNames      = "(other)"
)

// New creates an empty store. A nil clock means time.Now.
func New(lim Limits, now func() time.Time) *Store {
	if now == nil {
		now = time.Now
	}
	lim.MaxBytes = cmp.Or(lim.MaxBytes, 24<<20)
	lim.MaxSeries = cmp.Or(lim.MaxSeries, 10_000)
	lim.MaxSeriesPerMetric = cmp.Or(lim.MaxSeriesPerMetric, 2_000)
	lim.Retention = cmp.Or(lim.Retention, time.Hour)
	return &Store{now: now, lim: lim, hashes: map[uint64][]*memSeries{}, names: map[string]map[*memSeries]struct{}{},
		lossAt: map[string]int64{}, refused: map[string]*refusal{}, stats: Stats{Rejected: map[string]int64{}}}
}

// Append stores the samples of one data point. A histogram without some of its
// buckets gives wrong quantiles, so either all of them are accepted or none, and
// then reason says why. A repetition of the newest sample is accepted without
// effect, because exporters send a batch again when the answer got lost.
//
// pinned are traces worth keeping: each one is the example of a series that had
// no recent example.
func (s *Store) Append(point ...Sample) (reason string, pinned []trace.TraceID) {
	return s.store(point, 0)
}

// AppendOwn is Append for what this service computes itself. It has some room
// beyond the limits, because the moment somebody floods the store with series
// is when its own counters and alerts matter most.
func (s *Store) AppendOwn(point ...Sample) (reason string) {
	reason, _ = s.store(point, ownSeries)
	return reason
}

func (s *Store) store(point []Sample, extra int) (reason string, pinned []trace.TraceID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	dest, reason := s.reserve(point, extra, now)
	if reason != "" {
		s.stats.Rejected[reason] += int64(len(point))
		return reason, nil
	}
	for i := range point {
		p := &point[i]
		s.append(dest[i], p, now)
		if p.Exemplar != nil && s.addExemplar(dest[i], *p.Exemplar) {
			pinned = append(pinned, p.Exemplar.TraceID)
		}
	}
	s.shrink()
	return "", pinned
}

// reserve finds or creates the series of every sample. The result is valid
// until the next call.
func (s *Store) reserve(point []Sample, extra int, now time.Time) (dest []*memSeries, reason string) {
	ms := now.UnixMilli()
	dest = s.dest[:0]
	missing := 0
	for i := range point {
		p := &point[i]
		m := s.find(p.Labels, p.Labels.Hash())
		switch {
		case p.T < ms-s.lim.Retention.Milliseconds():
			return nil, ReasonTooOld
		case p.T > ms+maxAhead.Milliseconds():
			return nil, ReasonFuture
		case m == nil:
			missing++
		case p.T < m.last:
			return nil, ReasonOutOfOrder
		}
		dest = append(dest, m)
	}
	s.dest = dest
	if missing == 0 {
		return dest, ""
	}
	switch {
	case s.count+missing > s.lim.MaxSeries+extra:
		reason = ReasonSeriesLimit
	case extra > 0:
	case s.crowded(point, dest):
		reason = ReasonMetricLimit
	case s.bytes >= s.lim.MaxBytes && s.order.len() == 0:
		reason = ReasonMemory // nothing older is left to give way
	}
	for i := range dest {
		switch {
		case dest[i] != nil:
		case reason != "":
			s.noteRefused(&point[i])
		default:
			// Look again: the same labels may be twice in one point.
			if dest[i] = s.find(point[i].Labels, point[i].Labels.Hash()); dest[i] == nil {
				dest[i] = s.create(point[i].Labels)
			}
		}
	}
	return dest, reason
}

// crowded tells whether creating the missing series of a point would exceed
// the limit of a metric.
func (s *Store) crowded(point []Sample, dest []*memSeries) bool {
	name, missing := "", 0
	for i := range point {
		if dest[i] != nil {
			continue
		}
		if n := point[i].Labels.Get(metricName); n != name {
			name, missing = n, 0
		}
		if missing++; len(s.names[name])+missing > s.lim.MaxSeriesPerMetric {
			return true
		}
	}
	return false
}

func (s *Store) append(m *memSeries, p *Sample, now time.Time) {
	if p.T == m.last {
		return
	}
	if at := s.zeroAt(m, p); at >= now.Add(-s.lim.Retention).UnixMilli() {
		s.write(m, at, 0)
	}
	v := p.V
	if p.Kind == Delta {
		m.total += p.V
		v = m.total
	}
	if m.last != math.MinInt64 {
		m.interval = p.T - m.last
	}
	m.delta = p.Kind == Delta
	m.seen = now
	s.write(m, p.T, v)
	s.stats.Samples++
}

// zeroAt returns when to record that a counter was zero, or 0 for never.
func (s *Store) zeroAt(m *memSeries, p *Sample) int64 {
	created := m.last == math.MinInt64
	at := p.Start
	switch {
	case p.Start == 0 || p.Kind == Gauge || p.Kind == Delta && !created:
		return 0
	case created && p.Previous > at && p.Previous < p.T:
		at = p.Previous
	}
	if at <= m.last || at >= p.T || created && at <= max(s.lossAt[m.name], s.lossAt[otherNames]) {
		return 0
	}
	return at
}

func (s *Store) find(l labels.Labels, hash uint64) *memSeries {
	for _, m := range s.hashes[hash] {
		if labels.Equal(m.labels, l) {
			return m
		}
	}
	return nil
}

func (s *Store) create(l labels.Labels) *memSeries {
	m := &memSeries{labels: l, hash: l.Hash(), last: math.MinInt64}
	m.name = l.Get(metricName)
	s.hashes[m.hash] = append(s.hashes[m.hash], m)
	byName := s.names[m.name]
	if byName == nil {
		byName = map[*memSeries]struct{}{}
		s.names[m.name] = byName
	}
	byName[m] = struct{}{}
	s.count++
	s.bytes += m.fixedSize()
	return m
}

func (s *Store) noteLoss(name string, at int64) {
	if _, known := s.lossAt[name]; !known && len(s.lossAt) >= maxLossNames {
		name = otherNames
	}
	s.lossAt[name] = max(s.lossAt[name], at)
}

func (s *Store) noteRefused(p *Sample) {
	name, hash := p.Labels.Get(metricName), p.Labels.Hash()
	s.noteLoss(name, p.T)
	if s.refused[name] == nil && len(s.refused) >= maxRefusedNames {
		name = otherNames
	}
	r := s.refused[name]
	if r == nil {
		r = &refusal{series: map[uint64]struct{}{}}
		s.refused[name] = r
	}
	r.samples++
	if _, known := r.series[hash]; !known && s.refusedTotal < maxRefused {
		r.series[hash] = struct{}{}
		s.refusedTotal++
	}
}

func (m *memSeries) fixedSize() int64 {
	return seriesCost + int64(m.labels.ByteSize()) + int64(len(m.exemplars))*exemplarCost
}

func (s *Store) write(m *memSeries, t int64, v float64) {
	if m.open != nil && (m.open.NumSamples() >= samplesPerChunk || len(m.open.Bytes()) >= chunkenc.MaxBytesPerXORChunkBeforeAppend) {
		m.open.Compact()
		s.bytes += int64(len(m.open.Bytes())) + chunkCost
		m.sealed = append(m.sealed, chunk{min: m.openMin, max: m.last, data: m.open})
		s.order.push(m)
		m.open = nil
	}
	if m.open == nil {
		m.open = chunkenc.NewXOR2Chunk()
		// A new chunk always accepts an appender: the error is for corrupt data.
		m.app, _ = m.open.Appender()
		m.openMin = t
	}
	m.app.Append(0, t, v)
	m.last, m.stale = t, value.IsStaleNaN(v)
}

// shrink removes the oldest chunks until the store fits its budget.
func (s *Store) shrink() {
	for s.bytes > s.lim.MaxBytes && s.order.len() > 0 {
		s.stats.Evicted += int64(s.dropOldest())
	}
}

func (s *Store) dropOldest() int {
	m := s.order.pop()
	c := m.sealed[0]
	m.sealed[0] = chunk{}
	m.sealed = m.sealed[1:]
	s.bytes -= int64(len(c.data.Bytes())) + chunkCost
	return c.data.NumSamples()
}

// Maintain expires old data and marks the series that stopped reporting.
// The owner calls it every few seconds.
func (s *Store) Maintain() {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	oldest := now.Add(-s.lim.Retention).UnixMilli()
	for s.order.len() > 0 && s.order.peek().sealed[0].max < oldest {
		s.dropOldest()
	}
	maps.DeleteFunc(s.lossAt, func(_ string, at int64) bool { return at < oldest })

	var idle []*memSeries
	for _, list := range s.hashes {
		for _, m := range list {
			if after := m.staleAfter(); !m.stale && now.Sub(m.seen) > after {
				s.write(m, m.last+after.Milliseconds(), math.Float64frombits(value.StaleNaN))
			}
			if m.stale && now.Sub(m.seen) > maxStaleAfter {
				idle = append(idle, m)
			}
		}
	}
	// Series of pods that are gone make room for new ones before the limit
	// refuses anything. With room to spare they stay until they expire.
	slices.SortFunc(idle, func(a, b *memSeries) int { return a.seen.Compare(b.seen) })
	crowded := s.lim.MaxSeries * 9 / 10
	gone := map[*memSeries]bool{}
	for _, m := range idle {
		full := s.count-len(gone) > crowded || s.bytes > s.lim.MaxBytes || len(s.names[m.name]) > s.lim.MaxSeriesPerMetric*9/10
		if m.last < oldest || full {
			gone[m] = true
		}
	}
	s.remove(gone)
}

func (m *memSeries) staleAfter() time.Duration {
	if m.delta || m.interval == 0 {
		// Delta reporters stay silent while nothing happens.
		return maxStaleAfter
	}
	return min(max(time.Duration(m.interval)*time.Millisecond*missedExports, minStaleAfter), maxStaleAfter)
}

func (s *Store) remove(gone map[*memSeries]bool) {
	if len(gone) == 0 {
		return
	}
	now := s.now().UnixMilli()
	s.order.remove(func(m *memSeries) bool { return gone[m] })
	for m := range gone {
		s.noteLoss(m.name, now)
		for _, c := range m.sealed {
			s.bytes -= int64(len(c.data.Bytes())) + chunkCost
		}
		s.bytes -= m.fixedSize()
		s.count--
		rest := slices.DeleteFunc(s.hashes[m.hash], func(o *memSeries) bool { return o == m })
		if len(rest) == 0 {
			delete(s.hashes, m.hash)
		} else {
			s.hashes[m.hash] = rest
		}
		delete(s.names[m.name], m)
		if len(s.names[m.name]) == 0 {
			delete(s.names, m.name)
		}
	}
}

// Stats returns a copy of the counters.
func (s *Store) Stats() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := s.stats
	out.Series, out.Bytes = s.count, s.bytes
	out.Rejected = make(map[string]int64, len(s.stats.Rejected))
	for k, v := range s.stats.Rejected {
		out.Rejected[k] = v
	}
	out.Refused = make(map[string]Refusals, len(s.refused))
	for k, r := range s.refused {
		out.Refused[k] = Refusals{Series: len(r.series), Samples: r.samples}
	}
	return out
}

// fifo is a queue whose memory follows its length.
type fifo[T any] struct {
	items []T
	head  int
}

func (q *fifo[T]) len() int { return len(q.items) - q.head }
func (q *fifo[T]) push(v T) { q.items = append(q.items, v) }
func (q *fifo[T]) peek() T  { return q.items[q.head] }

func (q *fifo[T]) pop() T {
	var zero T
	v := q.items[q.head]
	q.items[q.head] = zero
	q.head++
	if q.head > 1024 && q.head > len(q.items)/2 {
		q.items = slices.Clone(q.items[q.head:])
		q.head = 0
	}
	return v
}

func (q *fifo[T]) remove(match func(T) bool) {
	q.items = slices.DeleteFunc(slices.Clone(q.items[q.head:]), match)
	q.head = 0
}
