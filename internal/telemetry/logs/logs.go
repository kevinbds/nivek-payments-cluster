// Package logs keeps the newest log records in a fixed amount of memory.
package logs

import (
	"cmp"
	"slices"
	"sync"

	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/model"
	"go.opentelemetry.io/otel/trace"
)

// Store is safe for concurrent use. Records leave in the order they came, so
// the first record of the store is also the first of its trace and of its
// service, and removing it never searches.
type Store struct {
	maxBytes int64

	mu        sync.RWMutex
	all       queue
	byTrace   map[trace.TraceID]*queue
	byService map[string]*queue
	stats     Stats
}

// Stats counts what happened since the start.
type Stats struct {
	Records  int
	Bytes    int64
	Accepted int64
	Evicted  int64
}

// New creates a store of at most maxBytes, 0 for a default.
func New(maxBytes int64) *Store {
	return &Store{maxBytes: cmp.Or(maxBytes, 8<<20), byTrace: map[trace.TraceID]*queue{}, byService: map[string]*queue{}}
}

// indexCost is the memory of a record in the three queues.
const indexCost = 64

// Add stores records and evicts the oldest ones over the budget. It returns how
// many it refused: a record that takes an eighth of the budget is a payload, and
// would push out what is worth more.
func (s *Store) Add(records []*model.Log) (tooLarge int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, l := range records {
		if l.Size() > s.maxBytes/8 {
			tooLarge++
			continue
		}
		s.all.push(l)
		push(s.byService, l.Service, l)
		if l.TraceID.IsValid() {
			push(s.byTrace, l.TraceID, l)
		}
		s.stats.Bytes += l.Size() + indexCost
		s.stats.Accepted++
	}
	for s.stats.Bytes > s.maxBytes && s.all.len() > 0 {
		l := s.all.pop()
		pop(s.byService, l.Service)
		if l.TraceID.IsValid() {
			pop(s.byTrace, l.TraceID)
		}
		s.stats.Bytes -= l.Size() + indexCost
		s.stats.Evicted++
	}
	return tooLarge
}

func push[K comparable](m map[K]*queue, k K, l *model.Log) {
	q := m[k]
	if q == nil {
		q = &queue{}
		m[k] = q
	}
	q.push(l)
}

func pop[K comparable](m map[K]*queue, k K) {
	if q := m[k]; q.pop() != nil && q.len() == 0 {
		delete(m, k)
	}
}

// Filter selects records. Zero fields match everything.
type Filter struct {
	TraceID     trace.TraceID
	Service     string
	MinSeverity int32
	Limit       int
}

// Find returns the newest records that match, oldest first.
func (s *Store) Find(f Filter) []*model.Log {
	s.mu.RLock()
	q := &s.all
	switch {
	case f.TraceID.IsValid():
		q = s.byTrace[f.TraceID]
	case f.Service != "":
		q = s.byService[f.Service]
	}
	out := []*model.Log{}
	if q != nil {
		for i := len(q.items) - 1; i >= q.head && (f.Limit <= 0 || len(out) < f.Limit); i-- {
			l := q.items[i]
			if l.SeverityNumber >= f.MinSeverity && (f.Service == "" || l.Service == f.Service) {
				out = append(out, l)
			}
		}
	}
	s.mu.RUnlock()
	// Services send in batches, so arrival is only roughly the order of time.
	slices.Reverse(out)
	slices.SortStableFunc(out, func(a, b *model.Log) int { return cmp.Compare(a.Time, b.Time) })
	return out
}

// Stats returns a copy of the counters.
func (s *Store) Stats() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := s.stats
	out.Records = s.all.len()
	return out
}

type queue struct {
	items []*model.Log
	head  int
}

func (q *queue) len() int          { return len(q.items) - q.head }
func (q *queue) push(l *model.Log) { q.items = append(q.items, l) }

func (q *queue) pop() *model.Log {
	l := q.items[q.head]
	q.items[q.head] = nil
	q.head++
	if q.head > 32 && q.head > len(q.items)/2 {
		q.items = slices.Clone(q.items[q.head:])
		q.head = 0
	}
	return l
}
