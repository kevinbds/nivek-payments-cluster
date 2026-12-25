package journal

import (
	"sync"
	"time"
)

// Line is one line of output of a pod.
type Line struct {
	N      int64 // position since the pod appeared, from 1
	At     time.Time
	Stream string
	Text   string
}

// MaxLine is how much of one line is kept.
const MaxLine = 8 << 10

// lineCost is what a line occupies besides its text.
const lineCost = 64

// Pods keeps the output and the memory use of each pod.
type Pods struct {
	mu    sync.Mutex
	limit int
	pods  map[string]*output
}

type output struct {
	lines   []Line
	size    int
	next    int64
	memory  int64
	changed chan struct{}
}

// NewPods keeps at most limit bytes of output per pod.
func NewPods(limit int) *Pods { return &Pods{limit: limit, pods: map[string]*output{}} }

func (p *Pods) of(pod string) *output {
	o := p.pods[pod]
	if o == nil {
		o = &output{changed: make(chan struct{})}
		p.pods[pod] = o
	}
	return o
}

// Append adds a line and drops the oldest ones over the limit.
func (p *Pods) Append(pod string, at time.Time, stream, text string) {
	if len(text) > MaxLine {
		text = text[:MaxLine] + " [line cut]"
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	o := p.of(pod)
	o.next++
	o.lines = append(o.lines, Line{N: o.next, At: at, Stream: stream, Text: text})
	o.size += len(text) + lineCost
	drop := 0
	for o.size > p.limit && drop < len(o.lines)-1 {
		o.size -= len(o.lines[drop].Text) + lineCost
		drop++
	}
	if drop > 0 {
		clear(o.lines[:drop]) // the array lives on, the text must not
		o.lines = o.lines[drop:]
	}
	close(o.changed)
	o.changed = make(chan struct{})
}

// After returns the lines after position n, and a channel that closes when
// there is more or when the pod is forgotten.
func (p *Pods) After(pod string, n int64) ([]Line, <-chan struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	o := p.of(pod)
	i := len(o.lines)
	for i > 0 && o.lines[i-1].N > n {
		i--
	}
	return append([]Line(nil), o.lines[i:]...), o.changed
}

// SetMemory records the last measured use in bytes.
func (p *Pods) SetMemory(pod string, bytes int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.of(pod).memory = bytes
}

// Memory is the last measured use, zero when unknown.
func (p *Pods) Memory(pod string) int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	if o := p.pods[pod]; o != nil {
		return o.memory
	}
	return 0
}

// Forget drops a pod that no longer exists.
func (p *Pods) Forget(pod string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if o := p.pods[pod]; o != nil {
		close(o.changed)
		delete(p.pods, pod)
	}
}
