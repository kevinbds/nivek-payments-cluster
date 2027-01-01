package multiverse

import (
	"runtime"
	"strings"
	"time"
)

// Step is something that happened.
type Step struct {
	N       int     `json:"n"`
	At      float64 `json:"at"`  // seconds since the start of the universe
	Pod     string  `json:"pod"` // or "customer"
	Kind    string  `json:"kind"`
	What    string  `json:"what"`
	Fault   Kind    `json:"fault,omitempty"`
	Order   string  `json:"order,omitempty"`
	Payment string  `json:"payment,omitempty"`
	Subject string  `json:"subject,omitempty"`
	// Attempt counts from 1: how many times this customer asked.
	Attempt int    `json:"attempt,omitempty"`
	Facts   []Fact `json:"facts,omitempty"`
	// State is there when the step changed a table.
	State *State `json:"state,omitempty"`
	// SQL is what a step of kind db sent, and Stack is who sent it, the
	// innermost function of this repository first.
	SQL   []SQL   `json:"sql,omitempty"`
	Stack []Place `json:"stack,omitempty"`
}

// Fact is something that a step changed.
type Fact struct {
	Kind    string `json:"kind"`
	Payment string `json:"payment,omitempty"`
	Order   string `json:"order,omitempty"`
	Account string `json:"account,omitempty"`
	Amount  int64  `json:"amount,omitempty"`
	Text    string `json:"text,omitempty"`
}

// Kinds of facts.
const (
	factPayment  = "payment"  // one was created, with this amount
	factStatus   = "status"   // it has another status, in Text
	factEntry    = "entry"    // the ledger recorded this amount in the account
	factBalance  = "balance"  // the balance of the account is now this
	factDelivery = "delivery" // the message of subject Text arrived for the Amount-th time
	factDead     = "dead"     // the message of subject Text went to the dead letters
)

// State is what is committed.
type State struct {
	Balances map[string]int64 `json:"balances"`
	Sums     map[string]int64 `json:"sums"`    // of the entries: what each balance should be
	Charges  map[string]int   `json:"charges"` // how many times each order took money
}

// SQL is a statement as it went to Postgres. An argument that is null is nil.
type SQL struct {
	Text string    `json:"text"`
	Args []*string `json:"args"`
}

// Place is a line of this repository.
type Place struct {
	File string `json:"file"`
	Line int    `json:"line"`
	Func string `json:"func"`
}

// here is the stack of the caller without what is not a service.
func here() []Place {
	const module = "github.com/kevinbds/nivek-payments-cluster/"
	pc := make([]uintptr, 64)
	frames := runtime.CallersFrames(pc[:runtime.Callers(2, pc)])
	var stack []Place
	for {
		f, more := frames.Next()
		if name, ours := strings.CutPrefix(f.Function, module); ours && !strings.HasPrefix(name, "internal/multiverse") {
			// The file may be an absolute path, and the name of a package is one here.
			_, file, _ := strings.Cut(f.File, name[:strings.LastIndex(name, "/")+1])
			stack = append(stack, Place{name[:strings.LastIndex(name, "/")+1] + file, f.Line, name[strings.LastIndex(name, "/")+1:]})
		}
		if !more {
			return stack
		}
	}
}

// note writes down a step. Everything in the fingerprint comes through here or settle.
func (w *world) note(p *pod, a act, fault Kind) {
	w.mix(uint64(w.step), p.String(), a.kind, a.what, string(fault))
	w.mix(uint64(time.Since(w.start)))
	if w.Record {
		w.trace = append(w.trace, Step{N: w.step, At: w.now(), Pod: p.String(), Kind: a.kind, What: a.what, Fault: fault,
			Order: a.order, Payment: a.payment, Subject: a.subject, Attempt: a.attempt, SQL: a.sql, Stack: a.stack})
	}
}

// fact keeps what changed until the step ends.
func (w *world) fact(f Fact) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.facts = append(w.facts, f)
}

func (w *world) settle() {
	w.mu.Lock()
	facts := w.facts
	w.facts = nil
	w.mu.Unlock()
	for _, f := range facts {
		w.mix(uint64(f.Amount), f.Kind, f.Payment, f.Order, f.Account, f.Text)
	}
	if len(facts) > 0 && w.Record {
		s := &w.trace[len(w.trace)-1]
		s.Facts = append(s.Facts, facts...)
		s.State = w.db.state()
	}
}

// mix adds a number and some words to the fingerprint (FNV-1a).
func (w *world) mix(n uint64, words ...string) {
	const prime = 1099511628211
	h := w.fingerprint
	for i := range 8 {
		h = (h ^ n>>(8*i)&0xff) * prime
	}
	for _, s := range words {
		for i := range len(s) {
			h = (h ^ uint64(s[i])) * prime
		}
		h = (h ^ 0xff) * prime // or "ab", "c" would be "a", "bc"
	}
	w.fingerprint = h
}
