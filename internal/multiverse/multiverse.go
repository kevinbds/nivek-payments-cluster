// Package multiverse runs the services in a world where nothing happens by
// chance. The clock belongs to testing/synctest, every random number comes from
// a seed, and each trip to the database or to the queue stops at a gate. One
// scheduler opens the gates, one at a time. Whom it lets go first, who crashes,
// who freezes and which answer gets lost is a universe, and the same universe
// always gives the same history. So a race that shows once in a thousand runs
// can be found, made smaller and played again.
//
// Above the gates runs the code of the pods: payments-api, outbox-relay,
// processor and ledger, with pgx and the consumers of natsx. Below them is a
// double of each thing that is not Go or not ours:
//
//   - Postgres, in postgres.go and statements.go. It knows the statements of
//     the services by their text and stops the universe at any other. Mirror
//     compares it with a real one, answer by answer.
//   - JetStream, in queue.go: work queues, redelivery and the duplicate window.
//   - The fraud model, which approves everything, the customer, and the crash
//     and the return of a pod, in services.go.
//
// It needs a *testing.T because only a test may set the clock and the random
// numbers of the standard library. The page runs a test binary too: see
// cmd/multiverse.
package multiverse

import (
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"testing"
	"testing/cryptotest"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
)

// Config says which protections of docs/concurrency.md are on.
type Config struct {
	Strategy    string `json:"strategy"`    // LEDGER_STRATEGY, except serializable
	Dedup       bool   `json:"dedup"`       // off is LAB_DISABLE_DEDUP
	Idempotency bool   `json:"idempotency"` // off is LAB_DISABLE_IDEMPOTENCY
	Outbox      bool   `json:"outbox"`      // off is LAB_DISABLE_OUTBOX
	// ManySessions lets transactions overlap, as on Linux. Otherwise there is
	// one session of Postgres for everybody, as in the browser.
	ManySessions bool `json:"many_sessions,omitempty"`
}

// Safe is how the services are deployed.
func Safe() Config {
	return Config{Strategy: "atomic", Dedup: true, Idempotency: true, Outbox: true}
}

func (c Config) set(t *testing.T) {
	t.Setenv("LEDGER_STRATEGY", c.Strategy)
	t.Setenv("LEDGER_OPENING_BALANCE", "10000")
	t.Setenv("LAB_DISABLE_DEDUP", strconv.FormatBool(!c.Dedup))
	t.Setenv("LAB_DISABLE_IDEMPOTENCY", strconv.FormatBool(!c.Idempotency))
	t.Setenv("LAB_DISABLE_OUTBOX", strconv.FormatBool(!c.Outbox))
}

// Order is something that a customer buys.
type Order struct {
	Key      string `json:"key"` // Idempotency-Key
	Customer string `json:"customer"`
	Merchant string `json:"merchant"`
	Amount   int64  `json:"amount"`
}

// Kind is what goes wrong.
type Kind string

const (
	Swap  Kind = "swap"  // another pod goes first
	Crash Kind = "crash" // the pod dies before the step
	Lose  Kind = "lose"  // the step happens, and its answer does not arrive
	Pause Kind = "pause" // the pod freezes for Arg seconds
)

// Fault is bad luck at one step. One that does not fit there, such as losing
// the answer of a step without one, does not happen.
type Fault struct {
	Step int  `json:"step"`
	Kind Kind `json:"kind"`
	Arg  int  `json:"arg,omitempty"`
}

// Universe is all that decides a history, besides the code and the Config.
type Universe struct {
	Seed   uint64  `json:"seed"`
	Orders []Order `json:"orders"`
	Faults []Fault `json:"faults"`
}

const (
	maxOrders = 3
	maxFaults = 6
	// stepsPerOrder is how long a purchase takes when nothing goes wrong, more
	// or less. Faults are spread over the whole history with it.
	stepsPerOrder = 34
)

// purchases are what Ana may buy in one day. All of them want the same balance,
// and it is not enough for the most expensive ones together.
var purchases = []int64{2590, 1200, 3400, 890, 4500}

// Born draws a universe from a seed.
func Born(seed uint64) Universe {
	r := rand.New(rand.NewPCG(seed, 0x6d756c7469766572))
	u := Universe{Seed: seed}
	for i := range 1 + r.IntN(maxOrders) {
		amount := purchases[0]
		if i > 0 {
			amount = purchases[r.IntN(len(purchases))]
		}
		u.Orders = append(u.Orders, Order{Key: "order-" + strconv.Itoa(i+1), Customer: "ana", Merchant: "coffee-shop", Amount: amount})
	}
	for range 1 + r.IntN(maxFaults) {
		f := Fault{Step: r.IntN(len(u.Orders) * stepsPerOrder)}
		switch x := r.IntN(100); {
		case x < 50:
			f.Kind, f.Arg = Swap, r.IntN(8)
		case x < 65:
			f.Kind = Crash
		case x < 85:
			f.Kind = Lose
		default:
			f.Kind, f.Arg = Pause, 1+r.IntN(20)
		}
		u.Faults = append(u.Faults, f)
	}
	return u
}

// What must never happen.
const (
	DoubleCharge = "double_charge" // an order took money more than once
	WrongBalance = "wrong_balance" // a balance is not the sum of its entries
	StuckPayment = "stuck_payment" // stopped before a final status, with nothing left to move it
	Endless      = "endless"       // the history did not end
)

// Violation is one of the above.
type Violation struct {
	Kind    string `json:"kind"`
	Order   string `json:"order,omitempty"`
	Account string `json:"account,omitempty"`
	Times   int    `json:"times"`
	Amount  int64  `json:"amount"`
}

// Result is what a universe gave.
type Result struct {
	Universe   Universe    `json:"universe"`
	Violations []Violation `json:"violations"`
	Steps      int         `json:"steps"`
	Seconds    float64     `json:"seconds"` // by the clock of the universe
	Happened   []Fault     `json:"happened"`
	// Fingerprint covers who did what, when, and what it changed.
	Fingerprint uint64 `json:"-"`
	// Broken says why the history means nothing: a double was asked for
	// something it does not know, or Postgres answered something else.
	Broken string `json:"broken,omitempty"`
	// Trace is there when it was asked for.
	Trace []Step `json:"trace,omitempty"`
	// Compared and Report are there when a Mirror took part.
	Compared int     `json:"compared,omitempty"`
	Report   *Report `json:"report,omitempty"`

	final string // the tables at the end
}

// Has says whether the universe failed in this way.
func (r Result) Has(kind string) bool {
	for _, v := range r.Violations {
		if v.Kind == kind {
			return true
		}
	}
	return false
}

func (r Result) String() string {
	return fmt.Sprintf("seed %d: %d orders, %d faults, %d steps, %v %s", r.Universe.Seed, len(r.Universe.Orders), len(r.Happened), r.Steps, r.Violations, r.Broken)
}

// Options are about watching a universe. They never change its history.
type Options struct {
	Record bool   // fill Result.Trace
	Mirror Mirror // run every statement in a real Postgres too. Not with ManySessions
}

var pods = []struct{ name, role string }{
	{"api", "api"}, {"relay", "relay"}, {"antifraud", "antifraud"}, {"processor", "processor"}, {"ledger-a", "ledger"}, {"ledger-b", "ledger"},
}

// Run plays a universe from the first order until nothing is left to do, or
// until something that must never happen does. It changes the variables and the
// random numbers of the whole process until it returns, so no other test may
// run at the same time.
func Run(t *testing.T, u Universe, c Config, o Options) (res Result) {
	c.set(t)
	broker := connection()
	pauses := platform.Jitter
	platform.Jitter = func(limit time.Duration) time.Duration { return pause(u.Seed, limit) }
	defer func() { platform.Jitter = pauses }()
	quiet(t)
	synctest.Test(t, func(t *testing.T) {
		cryptotest.SetGlobalRandom(t, u.Seed)
		w := newWorld(u, c, o, broker)
		for _, p := range pods {
			w.boot(p.name, p.role)
			synctest.Wait()
		}
		w.waiting = len(u.Orders)
		for _, order := range u.Orders {
			go w.customer(order)
			synctest.Wait()
		}
		ended := w.run()
		res = w.result(ended)
		if o.Mirror != nil && res.Broken == "" {
			w.judge(&res)
		}
		w.end()
		// The clock of the universe, for who waits on a timer to see that it is over.
		time.Sleep(2 * time.Minute)
		// A version 7 id never goes back in time, unless the clock does: that is a
		// new machine. Every universe starts at the same hour, before this one.
		uuid.NewV7()
	})
	res.Universe = Universe{Seed: u.Seed, Orders: full(u.Orders), Faults: full(u.Faults)}
	return res
}

func (w *world) result(ended bool) Result {
	r := Result{Violations: w.db.audit(), Steps: w.step, Seconds: w.now(), Happened: w.happened, Trace: w.trace, Broken: w.broken, final: w.db.dump()}
	switch {
	case len(r.Violations) > 0 || w.broken != "":
	case ended:
		r.Violations = w.db.stuck()
	default:
		r.Violations = []Violation{{Kind: Endless, Times: 1}}
	}
	r.Fingerprint = w.fingerprint
	r.Violations, r.Happened = full(r.Violations), full(r.Happened)
	return r
}

// full makes an empty list look empty in JSON too, and not null.
func full[T any](s []T) []T {
	if s == nil {
		return []T{}
	}
	return s
}

// quiet drops the log of the services. They complain about every fault.
func quiet(t *testing.T) {
	log := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	t.Cleanup(func() { slog.SetDefault(log) })
}

// pause is platform.Jitter in a universe. It depends on the hour and not on how
// many pauses came before, because pgx may open one connection more without
// changing the history.
func pause(seed uint64, limit time.Duration) time.Duration {
	x := seed ^ uint64(time.Now().UnixNano())
	x = (x ^ x>>30) * 0xbf58476d1ce4e5b9
	x = (x ^ x>>27) * 0x94d049bb133111eb
	return time.Duration((x ^ x>>31) % uint64(limit))
}
