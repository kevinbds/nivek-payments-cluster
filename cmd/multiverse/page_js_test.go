// Package page is the program behind runtime/src/multiverse.ts: it plays
// universes for a page, in a worker. It is a test binary because
// internal/multiverse needs a *testing.T, and it has no other use.
package page

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"syscall/js"
	"testing"

	"github.com/kevinbds/nivek-payments-cluster/internal/multiverse"
)

// call is one of the methods of multiverse.ts.
type call struct {
	method, input string
	answer        js.Value // takes an error or an answer, both as text
}

type input struct {
	Config   multiverse.Config    `json:"config"`
	Seed     uint64               `json:"seed"`
	Count    uint64               `json:"count"`
	Universe *multiverse.Universe `json:"universe"`
}

// TestPage answers calls until the worker ends.
func TestPage(t *testing.T) {
	host := js.Global().Get("universehost")
	if host.IsUndefined() {
		t.Skip("there is no page")
	}
	calls := make(chan call, 1)
	host.Call("ready", js.FuncOf(func(_ js.Value, args []js.Value) any {
		calls <- call{args[0].String(), args[1].String(), args[2]}
		return nil
	}))
	for c := range calls {
		out, err := serve(t, c)
		if err != nil {
			c.answer.Invoke(err.Error(), "")
			continue
		}
		c.answer.Invoke(js.Null(), out)
	}
}

func serve(t *testing.T, c call) (string, error) {
	var in input
	if err := json.Unmarshal([]byte(c.input), &in); err != nil {
		return "", err
	}
	if !slices.Contains([]string{"naive", "atomic", "optimistic", "pessimistic"}, in.Config.Strategy) {
		return "", fmt.Errorf("strategy %q is not one of a universe", in.Config.Strategy)
	}
	if in.Universe == nil {
		in.Universe = new(multiverse.Born(in.Seed))
	}
	var out any
	var err error
	switch c.method {
	case "play":
		out, err = play(t, in)
	case "tell":
		out, err = sound(multiverse.Run(t, *in.Universe, in.Config, multiverse.Options{Record: true}))
	case "shrink":
		out, err = shrink(t, in)
	case "check":
		out, err = check(t, in)
	default:
		err = errors.New("no method " + c.method)
	}
	if err != nil {
		return "", err
	}
	b, err := json.Marshal(out)
	return string(b), err
}

// sound refuses a history that means nothing.
func sound(r multiverse.Result) (multiverse.Result, error) {
	if r.Broken != "" {
		return r, errors.New(r.Broken)
	}
	return r, nil
}

type failure struct {
	Seed      uint64               `json:"seed"`
	Violation multiverse.Violation `json:"violation"`
}

type played struct {
	Failures    []failure `json:"failures"`
	Steps       int       `json:"steps"`
	Fingerprint string    `json:"fingerprint"`
}

func play(t *testing.T, in input) (played, error) {
	p, all := played{Failures: []failure{}}, uint64(0)
	for seed := in.Seed; seed < in.Seed+in.Count; seed++ {
		r, err := sound(multiverse.Run(t, multiverse.Born(seed), in.Config, multiverse.Options{}))
		if err != nil {
			return p, err
		}
		if len(r.Violations) > 0 {
			p.Failures = append(p.Failures, failure{seed, r.Violations[0]})
		}
		p.Steps += r.Steps
		all += r.Fingerprint
	}
	p.Fingerprint = fmt.Sprintf("%016x", all)
	return p, nil
}

type shrunk struct {
	Before multiverse.Result `json:"before"`
	After  multiverse.Result `json:"after"`
	Runs   int               `json:"runs"`
}

func shrink(t *testing.T, in input) (shrunk, error) {
	before, err := sound(multiverse.Run(t, *in.Universe, in.Config, multiverse.Options{}))
	if err != nil {
		return shrunk{}, err
	}
	if len(before.Violations) == 0 {
		return shrunk{Before: before, After: before}, nil
	}
	small, runs := multiverse.Shrink(t, before.Universe, in.Config, before.Violations[0].Kind)
	after, err := sound(multiverse.Run(t, small, in.Config, multiverse.Options{Record: true}))
	return shrunk{before, after, runs}, err
}

type checked struct {
	Result  multiverse.Result `json:"result"`
	Version string            `json:"version"`
}

// prepared says that the tables are there. A worker has one Postgres at most.
var prepared bool

func check(t *testing.T, in input) (checked, error) {
	if !prepared {
		multiverse.Prepare(postgres{})
		prepared = true
	}
	double := multiverse.Run(t, *in.Universe, in.Config, multiverse.Options{})
	r, err := sound(multiverse.Run(t, *in.Universe, in.Config, multiverse.Options{Mirror: postgres{}}))
	if err == nil && r.Fingerprint != double.Fingerprint {
		err = errors.New("the history was another one with a real Postgres")
	}
	return checked{r, multiverse.Version(postgres{})}, err
}

// postgres is the one of images/postgres, in the same worker.
type postgres struct{}

func (postgres) Exchange(raw []byte) []byte {
	in := js.Global().Get("Uint8Array").New(len(raw))
	js.CopyBytesToJS(in, raw)
	out := js.Global().Get("universehost").Call("postgres", in)
	b := make([]byte, out.Length())
	js.CopyBytesToGo(b, out)
	return b
}
