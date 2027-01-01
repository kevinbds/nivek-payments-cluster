package store

import (
	"maps"
	"reflect"
	"slices"
	"sync"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
)

// Change is one object before and after a transaction. Old is nil for a new
// object and New is nil for a deleted one.
type Change struct {
	Old, New any
}

// Table holds the objects of one kind. Objects are immutable once stored:
// readers keep pointers without a copy, writers replace the object.
type Table[T any] struct {
	items map[string]*T
	undo  *[]func()
	log   *[]Change
}

// Get returns nil when there is no such object.
func (t *Table[T]) Get(name string) *T { return t.items[name] }

// Len is the number of objects.
func (t *Table[T]) Len() int { return len(t.items) }

// List returns the objects ordered by name.
func (t *Table[T]) List() []*T {
	out := make([]*T, 0, len(t.items))
	for _, name := range slices.Sorted(maps.Keys(t.items)) {
		out = append(out, t.items[name])
	}
	return out
}

// Put stores v, which must not be modified afterwards. Storing an equal object
// is not a change, so a reconcile that decides nothing new wakes nobody.
func (t *Table[T]) Put(name string, v *T) {
	old := t.items[name]
	if old != nil && reflect.DeepEqual(old, v) {
		return
	}
	t.record(name, old, v)
	t.items[name] = v
}

// Modify replaces an object by a modified copy. The copy is shallow: f must
// assign new maps and slices, not write into the ones it finds. A missing
// object is ignored, because it may have been deleted meanwhile.
func (t *Table[T]) Modify(name string, f func(*T)) {
	if old := t.items[name]; old != nil {
		v := *old
		f(&v)
		t.Put(name, &v)
	}
}

// Delete removes an object if it exists.
func (t *Table[T]) Delete(name string) {
	if old := t.items[name]; old != nil {
		t.record(name, old, nil)
		delete(t.items, name)
	}
}

func (t *Table[T]) record(name string, old, now *T) {
	var c Change
	if old != nil {
		c.Old = old
	}
	if now != nil {
		c.New = now
	}
	*t.log = append(*t.log, c)
	*t.undo = append(*t.undo, func() {
		if old == nil {
			delete(t.items, name)
		} else {
			t.items[name] = old
		}
	})
}

// Tables is the whole state.
type Tables struct {
	ConfigMaps  Table[manifest.ConfigMap]
	Claims      Table[manifest.Claim]
	Services    Table[Service]
	Deployments Table[Deployment]
	Autoscalers Table[Autoscaler]
	ReplicaSets Table[ReplicaSet]
	Pods        Table[Pod]
	Endpoints   Table[Endpoints]
	Nodes       Table[Node]
	// Sequence numbers pods in creation order.
	Sequence int64
}

// PodsOf lists the pods of a revision.
func (t *Tables) PodsOf(replicaSet string) []*Pod {
	return slices.DeleteFunc(t.Pods.List(), func(p *Pod) bool { return p.ReplicaSet != replicaSet })
}

// Store runs one transaction at a time and tells subscribers what changed.
type Store struct {
	mu      sync.RWMutex
	t       Tables
	undo    []func()
	log     []Change
	version uint64

	subscribers []func([]Change)

	flushing sync.Mutex
	saved    uint64
	disk     *disk // nil keeps everything in memory
	dirty    chan struct{}
}

// Open loads the state from a directory. An empty dir means memory only.
func Open(dir string) (*Store, error) {
	s := &Store{dirty: make(chan struct{}, 1)}
	var snap snapshot
	if dir != "" {
		d, err := openDisk(dir, &snap)
		if err != nil {
			return nil, err
		}
		s.disk = d
	}
	s.t.Sequence = snap.Sequence
	fill(s, &s.t.ConfigMaps, snap.ConfigMaps)
	fill(s, &s.t.Claims, snap.Claims)
	fill(s, &s.t.Services, snap.Services)
	fill(s, &s.t.Deployments, snap.Deployments)
	fill(s, &s.t.Autoscalers, snap.Autoscalers)
	fill(s, &s.t.ReplicaSets, snap.ReplicaSets)
	fill(s, &s.t.Pods, snap.Pods)
	fill(s, &s.t.Endpoints, nil)
	fill(s, &s.t.Nodes, nil)
	return s, nil
}

func fill[T any](s *Store, t *Table[T], items map[string]*T) {
	if items == nil {
		items = map[string]*T{}
	}
	t.items, t.undo, t.log = items, &s.undo, &s.log
}

// Subscribe adds a listener. It runs after each transaction, outside the lock
// and must return quickly. Subscribe before the first transaction.
func (s *Store) Subscribe(f func([]Change)) { s.subscribers = append(s.subscribers, f) }

// View reads a consistent state. f must not write or keep the tables.
func (s *Store) View(f func(*Tables)) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	f(&s.t)
}

// Update runs a transaction. When f fails nothing changes.
func (s *Store) Update(f func(*Tables) error) error {
	changes, err := s.commit(f)
	if err != nil || len(changes) == 0 {
		return err
	}
	for _, notify := range s.subscribers {
		notify(changes)
	}
	select {
	case s.dirty <- struct{}{}:
	default:
	}
	return nil
}

func (s *Store) commit(f func(*Tables) error) ([]Change, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sequence := s.t.Sequence
	defer func() { s.undo, s.log = nil, nil }()
	if err := f(&s.t); err != nil {
		for _, undo := range slices.Backward(s.undo) {
			undo()
		}
		s.t.Sequence = sequence
		return nil, err
	}
	if len(s.log) > 0 {
		s.version++
	}
	return s.log, nil
}
