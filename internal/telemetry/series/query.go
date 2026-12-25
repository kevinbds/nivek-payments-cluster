package series

import (
	"context"
	"maps"
	"slices"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/util/annotations"
)

// Querier implements storage.Queryable, which is all the Prometheus engine
// asks from a database.
func (s *Store) Querier(mint, maxt int64) (storage.Querier, error) {
	return &querier{store: s, mint: mint, maxt: maxt}, nil
}

type querier struct {
	store      *Store
	mint, maxt int64
}

func (*querier) Close() error { return nil }

// match returns the series that satisfy every matcher. Queries name their
// metric almost always, and a metric has few series, so filtering the series
// of one name is enough and costs no index memory. The caller holds the lock.
func (s *Store) match(matchers []*labels.Matcher) []*memSeries {
	var out []*memSeries
	filter := func(set map[*memSeries]struct{}) {
		for m := range set {
			if matches(m.labels, matchers) {
				out = append(out, m)
			}
		}
	}
	for _, m := range matchers {
		if m.Name == labels.MetricName && m.Type == labels.MatchEqual {
			filter(s.names[m.Value])
			return out
		}
	}
	for _, set := range s.names {
		filter(set)
	}
	return out
}

func matches(l labels.Labels, matchers []*labels.Matcher) bool {
	for _, m := range matchers {
		if !m.Matches(l.Get(m.Name)) {
			return false
		}
	}
	return true
}

func (m *memSeries) first() int64 {
	if len(m.sealed) > 0 {
		return m.sealed[0].min
	}
	return m.openMin
}

// LabelsOnly is what storage.SelectHints.Func says when nobody will read samples.
const LabelsOnly = "series"

// Select copies the chunk list and the chunk being written, so the engine
// reads without holding the lock.
func (q *querier) Select(ctx context.Context, sorted bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	mint, maxt := q.mint, q.maxt
	if hints != nil {
		mint, maxt = hints.Start, hints.End
	}
	q.store.mu.RLock()
	found := q.store.match(matchers)
	set := &seriesSet{at: -1, ctx: ctx, list: make([]storage.Series, 0, len(found))}
	for _, m := range found {
		if m.last < mint || m.first() > maxt {
			continue
		}
		if hints != nil && hints.Func == LabelsOnly {
			set.list = append(set.list, &storage.SeriesEntry{Lset: m.labels})
			continue
		}
		var chunks []chunkenc.Iterable
		for _, c := range m.sealed {
			if c.max >= mint && c.min <= maxt {
				chunks = append(chunks, c.data)
			}
		}
		if m.last >= mint && m.openMin <= maxt {
			data := chunkenc.NewXOR2Chunk()
			data.Reset(slices.Clone(m.open.Bytes()))
			chunks = append(chunks, data)
		}
		if len(chunks) == 0 {
			continue // the range falls between two chunks
		}
		set.list = append(set.list, &storage.SeriesEntry{Lset: m.labels, SampleIteratorFn: func(reuse chunkenc.Iterator) chunkenc.Iterator {
			return storage.ChainSampleIteratorFromIterables(reuse, chunks)
		}})
	}
	q.store.mu.RUnlock()
	if sorted {
		slices.SortFunc(set.list, func(a, b storage.Series) int { return labels.Compare(a.Labels(), b.Labels()) })
	}
	return set
}

func (q *querier) each(matchers []*labels.Matcher, f func(labels.Labels)) {
	q.store.mu.RLock()
	defer q.store.mu.RUnlock()
	for _, m := range q.store.match(matchers) {
		if m.last >= q.mint && m.first() <= q.maxt {
			f(m.labels)
		}
	}
}

func (q *querier) LabelValues(_ context.Context, name string, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	found := map[string]struct{}{}
	q.each(matchers, func(l labels.Labels) {
		if v := l.Get(name); v != "" {
			found[v] = struct{}{}
		}
	})
	out, _ := hints.ApplyLimit(slices.Sorted(maps.Keys(found)))
	return out, nil, nil
}

func (q *querier) LabelNames(_ context.Context, hints *storage.LabelHints, matchers ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	found := map[string]struct{}{}
	q.each(matchers, func(l labels.Labels) { l.Range(func(l labels.Label) { found[l.Name] = struct{}{} }) })
	out, _ := hints.ApplyLimit(slices.Sorted(maps.Keys(found)))
	return out, nil, nil
}

type seriesSet struct {
	ctx  context.Context
	list []storage.Series
	at   int
}

func (s *seriesSet) Next() bool {
	s.at++
	return s.at < len(s.list) && s.ctx.Err() == nil
}
func (s *seriesSet) At() storage.Series              { return s.list[s.at] }
func (s *seriesSet) Err() error                      { return s.ctx.Err() }
func (*seriesSet) Warnings() annotations.Annotations { return nil }
