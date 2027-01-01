// Package host is where pods run. The controllers know this interface only;
// podhost implements it over the browser kernel and process over Linux.
package host

import (
	"context"
	"net"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
)

// Spec is what a host needs to start a pod. The JSON is the PodSpec of
// docs/contracts.md.
type Spec struct {
	Name      string            `json:"name"`
	Image     string            `json:"image"`
	Args      []string          `json:"args"`
	Env       map[string]string `json:"env"`
	MemoryMiB int64             `json:"memoryMiB"`
	Volume    *Volume           `json:"volume,omitempty"`
	Labels    map[string]string `json:"labels"`
	Node      string            `json:"node,omitempty"`  // the device that joined where it runs
	Egress    []string          `json:"egress,omitzero"` // nil sets no limit on this device
	// Services are the names the pod may dial. The browser kernel resolves
	// names when they are used and does not need them.
	Services []string `json:"-"`
}

// Volume is a claim and where the pod sees it.
type Volume struct {
	Name string `json:"name"`
	Path string `json:"path"`
}

// EventType says what an Event is about.
type EventType string

// Types of events, the ones of PodEvent and NodeEvent in docs/contracts.md.
const (
	Started EventType = "started"
	Exited  EventType = "exited"
	Log     EventType = "log"
	Usage   EventType = "usage"

	NodeJoined EventType = "joined"
	NodeAlive  EventType = "alive"
	NodeLeft   EventType = "left"
)

// Reasons of an exit.
const (
	Completed = "Completed"
	Error     = "Error"
	OOMKilled = "OOMKilled"
	Killed    = "Killed"
)

// Event is the PodEvent of docs/contracts.md or, with Node instead of Pod, the
// NodeEvent. At is in milliseconds.
type Event struct {
	Pod         string    `json:"pod"`
	Type        EventType `json:"type"`
	At          int64     `json:"at"`
	Code        int       `json:"code"`
	Reason      string    `json:"reason"`
	Stream      string    `json:"stream"`
	Line        string    `json:"line"`
	MemoryBytes int64     `json:"memoryBytes"`

	Node      string            `json:"node"`
	Labels    map[string]string `json:"labels"`
	MemoryMiB int64             `json:"memoryMiB"`
}

// Time is when the event happened.
func (e Event) Time() time.Time { return time.UnixMilli(e.At) }

// Host creates and kills pods. A host never restarts anything by itself.
type Host interface {
	// Watch starts to deliver events, in order. emit must not block. Call it
	// once, before anything else. A device that is there already joins again,
	// with the time of the first time.
	Watch(emit func(Event))
	// Create returns when the pod exists. After an error it does not exist, and
	// no event tells about it. The name of a pod is free again after its exited
	// event.
	Create(ctx context.Context, spec Spec) error
	// Terminate asks the pod to stop and kills it after grace, at once when
	// grace is zero. It does not wait: the end is an event. It has no effect on
	// a pod that is not running, and may be repeated.
	Terminate(name string, grace time.Duration)
	// Running lists the pods. Events about pods that are not in the list were
	// emitted before Running returns.
	Running(ctx context.Context) ([]string, error)
	// SetEndpoints replaces the pods behind a service. nil ports remove it.
	SetEndpoints(service string, ports []manifest.ServicePort, pods []string) error
	// Dial connects to a service, or to one pod with "<pod>.pod".
	Dial(ctx context.Context, name string, port int) (net.Conn, error)
}
