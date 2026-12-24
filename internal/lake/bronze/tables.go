package bronze

import (
	"context"
	"sync"

	"github.com/kevinbds/nivek-payments-cluster/internal/lake/iceberg"
)

// tables keeps one handle per table, so commits of this process queue up
// instead of racing each other through the store.
type tables struct {
	catalog *iceberg.Catalog
	mu      sync.Mutex
	handles map[string]*iceberg.Table
}

func (s *tables) open(ctx context.Context, name string, cols []iceberg.Field) (*iceberg.Table, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if t := s.handles[name]; t != nil {
		return t, nil
	}
	t, err := s.catalog.LoadOrCreate(ctx, name, cols, byDay, nil)
	if err != nil {
		return nil, err
	}
	if s.handles == nil {
		s.handles = map[string]*iceberg.Table{}
	}
	s.handles[name] = t
	return t, nil
}
