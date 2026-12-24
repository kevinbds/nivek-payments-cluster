// Package journal keeps what happened lately, in memory and with a limit: the
// events of the cluster and the output of each pod.
package journal

import (
	"sync"
	"time"
)

// Severity of an event, with the names Kubernetes uses.
const (
	Normal  = "Normal"
	Warning = "Warning"
)

// Event is something a controller did or noticed.
type Event struct {
	// ID grows, also from one run of the control plane to the next.
	ID      int64     `json:"id"`
	At      time.Time `json:"at"`
	Type    string    `json:"type"`
	Reason  string    `json:"reason"`
	Object  string    `json:"object"` // Kind/name
	Message string    `json:"message"`
}

// Events is a ring that can be followed.
type Events struct {
	mu      sync.Mutex
	limit   int
	next    int64
	list    []Event
	changed chan struct{} // closed and replaced at each event
}

// NewEvents keeps the last limit events.
func NewEvents(limit int) *Events {
	// Starting at the clock keeps the ids growing after a restart without
	// writing a counter to disk. There is room for a million events a second
	// before 2^53, the largest integer JavaScript represents exactly.
	return &Events{limit: limit, next: time.Now().UnixMilli() * 1000, changed: make(chan struct{})}
}

// Add records an event.
func (e *Events) Add(severity, reason, object, message string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.next++
	e.list = append(e.list, Event{ID: e.next, At: time.Now(), Type: severity, Reason: reason, Object: object, Message: message})
	if len(e.list) > e.limit {
		e.list = append([]Event(nil), e.list[len(e.list)-e.limit:]...)
	}
	close(e.changed)
	e.changed = make(chan struct{})
}

// After returns the events with a larger id, and a channel that closes when
// there is more. A slow reader misses the oldest ones instead of holding
// memory.
func (e *Events) After(id int64) ([]Event, <-chan struct{}) {
	e.mu.Lock()
	defer e.mu.Unlock()
	i := len(e.list)
	for i > 0 && e.list[i-1].ID > id {
		i--
	}
	return append([]Event(nil), e.list[i:]...), e.changed
}
