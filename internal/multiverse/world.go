package multiverse

import (
	"cmp"
	"errors"
	"slices"
	"sync"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats.go"
)

// answer is what a gate says to who waits at it.
type answer int

const (
	pass answer = iota
	lost        // do it, and do not tell who asked
	die         // do nothing: the pod is dead
)

var errGone = errors.New("connection reset by peer")

// Kinds of steps.
const (
	stepDB      = "db"      // a request to Postgres, or the end of a transaction
	stepLock    = "lock"    // got a row that another transaction had
	stepPull    = "pull"    // a message arrives
	stepPublish = "publish" // a message leaves
	stepAck     = "ack"     // done with a message, or not
	stepSend    = "send"    // the customer asks
	stepAnswer  = "answer"  // the API answers
	stepCrash   = "crash"
	stepPause   = "pause"
	stepReturn  = "return" // a new process in the place of a dead one
)

// act is something that a pod is about to do.
type act struct {
	kind string
	what string // together with kind, the same words in every run
	// The rest is for the trace.
	order, payment, subject string
	attempt                 int
	sql                     []SQL
	stack                   []Place
}

// gate is an act that waits for its turn.
type gate struct {
	act
	pod   *pod // nil for a customer
	ready func() bool
	since int // the step at which it arrived
	seq   int
	open  chan answer
}

// world is a universe while it runs.
type world struct {
	Options
	config   Config
	orders   []Order
	faults   map[int]Fault
	start    time.Time
	db       *database
	queue    *queue
	broker   *nats.Conn
	pods     map[string]*pod
	returns  []comeback
	last     *pod // who did the last step
	step     int
	happened []Fault
	broken   string
	arrived  chan struct{}

	mu       sync.Mutex
	gates    []*gate
	seq      int
	closing  bool
	auditing bool // the history is over and nobody waits for a turn
	waiting  int  // customers without an answer
	facts    []Fact

	fingerprint uint64
	trace       []Step
	compared    int
}

type comeback struct {
	at  time.Time
	pod *pod
}

func newWorld(u Universe, c Config, o Options, broker *nats.Conn) *world {
	w := &world{Options: o, config: c, orders: u.Orders, faults: map[int]Fault{}, start: time.Now(), broker: broker, pods: map[string]*pod{}, arrived: make(chan struct{}, 1)}
	for _, f := range u.Faults {
		w.faults[f.Step] = f
	}
	w.db = newDatabase(w)
	w.queue = &queue{w: w, ids: map[string]time.Time{}}
	if o.Mirror != nil {
		empty(o.Mirror)
	}
	return w
}

func (w *world) now() float64 { return time.Since(w.start).Seconds() }

// enter waits for the turn of an act. ready tells whether it could happen now,
// and cut is closed when who asked gave up.
func (w *world) enter(p *pod, a act, ready func() bool, cut <-chan struct{}) answer {
	w.mu.Lock()
	if w.closing || p != nil && p.dead.Load() {
		w.mu.Unlock()
		return die
	}
	if w.auditing {
		w.mu.Unlock()
		return pass
	}
	w.seq++
	g := &gate{act: a, pod: p, ready: ready, since: w.step, seq: w.seq, open: make(chan answer, 1)}
	w.gates = append(w.gates, g)
	w.mu.Unlock()
	w.nudge()
	select {
	case v := <-g.open:
		return v
	case <-cut:
		w.leave(g)
		return die
	}
}

func (w *world) leave(g *gate) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.gates = slices.DeleteFunc(w.gates, func(o *gate) bool { return o == g })
}

// nudge wakes the scheduler when it sleeps.
func (w *world) nudge() {
	select {
	case w.arrived <- struct{}{}:
	default:
	}
}

func (p *pod) String() string {
	if p == nil {
		return "customer"
	}
	return p.name
}

// runnable lists who could go now. The order cannot come from who arrived
// first, because goroutines that wake together arrive in any order.
func (w *world) runnable() []*gate {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := time.Now()
	var can []*gate
	for _, g := range w.gates {
		if (g.pod == nil || !now.Before(g.pod.frozen)) && (g.ready == nil || g.ready()) {
			can = append(can, g)
		}
	}
	slices.SortFunc(can, func(a, b *gate) int {
		return cmp.Or(cmp.Compare(a.since, b.since), cmp.Compare(a.pod.String(), b.pod.String()),
			cmp.Compare(a.kind, b.kind), cmp.Compare(a.what, b.what), cmp.Compare(a.seq, b.seq))
	})
	return can
}

// calm is the choice of a day without bad luck: who is working goes on until it stops.
func (w *world) calm(can []*gate) int {
	return max(0, slices.IndexFunc(can, func(g *gate) bool { return g.pod != nil && g.pod == w.last }))
}

const (
	maxSteps = 2000
	maxTime  = 10 * time.Minute
)

// run opens gates until the history ends. It returns false when it went on for too long.
func (w *world) run() bool {
	for {
		synctest.Wait()
		if w.broken != "" || len(w.db.audit()) > 0 || w.over() {
			return true
		}
		if w.step >= maxSteps || time.Since(w.start) > maxTime {
			return false
		}
		if w.comeback() {
			continue
		}
		can := w.runnable()
		if len(can) == 0 {
			w.sleep()
			continue
		}
		i := w.calm(can)
		f, bad := w.faults[w.step]
		bad = bad && fits(f, can, i)
		w.step++
		if !bad {
			w.do(can[i], pass, "")
			continue
		}
		w.happened = append(w.happened, f)
		switch f.Kind {
		case Swap:
			j := f.Arg % (len(can) - 1)
			if j >= i {
				j++
			}
			w.do(can[j], pass, Swap)
		case Lose:
			w.do(can[i], lost, Lose)
		case Crash:
			w.crash(can[i])
		case Pause:
			p := can[i].pod
			p.frozen = time.Now().Add(time.Duration(f.Arg) * time.Second)
			w.note(p, can[i].before(stepPause), Pause)
			if w.last == p {
				w.last = nil
			}
		}
	}
}

func fits(f Fault, can []*gate, i int) bool {
	switch f.Kind {
	case Swap:
		return len(can) > 1
	case Lose:
		return slices.Contains([]string{stepDB, stepPublish, stepAck, stepAnswer}, can[i].kind)
	case Crash, Pause:
		return can[i].pod != nil
	}
	return false
}

// do opens a gate and waits until everybody stops again.
func (w *world) do(g *gate, v answer, fault Kind) {
	w.last = g.pod
	w.note(g.pod, g.act, fault)
	w.leave(g)
	g.open <- v
	synctest.Wait()
	w.settle()
}

// before is the step of a pod that stopped instead of doing the act.
func (a act) before(kind string) act {
	return act{kind: kind, what: beforeWord + a.what, order: a.order, payment: a.payment, subject: a.subject}
}

const beforeWord = "before "

const returnsAfter = time.Second

// crash ends a pod: its connections break, Postgres undoes what was open, and
// nothing that its goroutines still try arrives anywhere.
func (w *world) crash(g *gate) {
	p := g.pod
	w.note(p, g.before(stepCrash), Crash)
	w.mu.Lock()
	p.dead.Store(true)
	var mine []*gate
	w.gates = slices.DeleteFunc(w.gates, func(o *gate) bool {
		if o.pod == p {
			mine = append(mine, o)
		}
		return o.pod == p
	})
	w.mu.Unlock()
	p.hangUp()
	slices.SortFunc(mine, func(a, b *gate) int { return cmp.Compare(a.seq, b.seq) })
	for _, o := range mine {
		o.open <- die
		synctest.Wait()
	}
	p.stop()
	synctest.Wait()
	w.returns = append(w.returns, comeback{time.Now().Add(returnsAfter), p})
	w.last = nil
	w.settle()
}

// comeback starts the next process whose time has come.
func (w *world) comeback() bool {
	now := time.Now()
	i := slices.IndexFunc(w.returns, func(c comeback) bool { return !now.Before(c.at) })
	if i < 0 {
		return false
	}
	p := w.returns[i].pod
	w.returns = slices.Delete(w.returns, i, i+1)
	w.note(p, act{kind: stepReturn, what: "a new process"}, "")
	w.boot(p.name, p.role)
	synctest.Wait()
	return true
}

// sleep lets the clock run to the next thing that can happen. The clock of
// synctest jumps, so nobody really waits.
func (w *world) sleep() {
	now := time.Now()
	next := now.Add(maxTime)
	soon := func(t time.Time) {
		if t.After(now) && t.Before(next) {
			next = t
		}
	}
	for _, p := range w.pods {
		soon(p.frozen)
	}
	for _, c := range w.returns {
		soon(c.at)
	}
	w.queue.due(soon)
	select {
	case <-w.arrived:
	default:
	}
	timer := time.NewTimer(next.Sub(now))
	defer timer.Stop()
	select {
	case <-w.arrived:
	case <-timer.C:
	}
}

// over: every customer has an answer, every event and message was handled, and
// nobody is in the middle of something. Who froze with half a transaction may
// still finish it.
func (w *world) over() bool {
	if len(w.returns) > 0 || w.db.pending() || len(w.queue.messages) > 0 {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.waiting == 0 && !slices.ContainsFunc(w.gates, func(g *gate) bool { return g.kind != stepPull })
}

// end turns everybody away. synctest needs every goroutine to return.
func (w *world) end() {
	w.mu.Lock()
	w.closing = true
	left := w.gates
	w.gates = nil
	w.mu.Unlock()
	for _, p := range w.pods {
		if !p.dead.Swap(true) {
			p.stop()
		}
	}
	for _, g := range left {
		g.open <- die
	}
}
