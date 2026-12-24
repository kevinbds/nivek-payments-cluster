// Package workqueue holds the names of the objects a controller must look at.
package workqueue

import (
	"context"
	"sync"
	"time"
)

// Queue gives each key to one worker at a time. A key added many times before
// a worker takes it is processed once. A key added while a worker has it is
// processed again afterwards, so no change is missed.
type Queue struct {
	mu       sync.Mutex
	order    []string
	waiting  map[string]bool // in order, or to be added when Done
	busy     map[string]bool
	timers   map[string]*delayed
	failures map[string]int
	wake     chan struct{}
	closed   bool

	base, max time.Duration
}

type delayed struct {
	at    time.Time
	timer *time.Timer
}

// New makes a queue whose Retry waits base, then twice that, up to max.
func New(base, max time.Duration) *Queue {
	return &Queue{waiting: map[string]bool{}, busy: map[string]bool{}, timers: map[string]*delayed{}, failures: map[string]int{},
		wake: make(chan struct{}, 1), base: base, max: max}
}

// Add asks for a key to be processed.
func (q *Queue) Add(key string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.add(key)
}

func (q *Queue) add(key string) {
	if q.closed || q.waiting[key] {
		return
	}
	q.waiting[key] = true
	if !q.busy[key] {
		q.order = append(q.order, key)
		q.signal()
	}
}

func (q *Queue) signal() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// AddAfter is Add in the future. Only the earliest time of a key counts: the
// reconcile that it causes asks again if it needs a later one.
func (q *Queue) AddAfter(key string, wait time.Duration) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if wait <= 0 {
		q.add(key)
		return
	}
	at := time.Now().Add(wait)
	if d := q.timers[key]; q.closed || (d != nil && !at.Before(d.at)) {
		return
	} else if d != nil {
		d.timer.Stop()
	}
	d := &delayed{at: at}
	d.timer = time.AfterFunc(wait, func() {
		q.mu.Lock()
		defer q.mu.Unlock()
		if q.timers[key] == d {
			delete(q.timers, key)
			q.add(key)
		}
	})
	q.timers[key] = d
}

// Retry adds a key that failed, with exponential back-off until Forget.
func (q *Queue) Retry(key string) {
	q.mu.Lock()
	n := q.failures[key]
	q.failures[key] = n + 1
	q.mu.Unlock()
	wait := q.max
	if n < 30 {
		wait = min(q.base<<n, q.max)
	}
	q.AddAfter(key, wait)
}

// Forget clears the failures of a key that succeeded.
func (q *Queue) Forget(key string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.failures, key)
}

// Next waits for a key. The caller must call Done with it. It returns false
// when ctx ends.
func (q *Queue) Next(ctx context.Context) (string, bool) {
	for {
		if ctx.Err() != nil {
			return "", false
		}
		q.mu.Lock()
		if len(q.order) > 0 {
			key := q.order[0]
			q.order = q.order[1:]
			delete(q.waiting, key)
			q.busy[key] = true
			if len(q.order) > 0 {
				q.signal() // another worker may be idle
			}
			q.mu.Unlock()
			return key, true
		}
		q.mu.Unlock()
		select {
		case <-ctx.Done():
			return "", false
		case <-q.wake:
		}
	}
}

// Done releases a key.
func (q *Queue) Done(key string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.busy, key)
	if q.waiting[key] {
		q.order = append(q.order, key)
		q.signal()
	}
}

// Close stops the timers. Keys added later are ignored.
func (q *Queue) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed = true
	for _, d := range q.timers {
		d.timer.Stop()
	}
	clear(q.timers)
}
