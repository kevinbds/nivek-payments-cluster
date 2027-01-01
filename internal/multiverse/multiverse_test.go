package multiverse

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

var universes = flag.Int("universes", 200, "how many seeds TestEverythingOn plays with each strategy")

func with(f func(*Config)) Config { c := Safe(); f(&c); return c }

// configs are the ones that the tests play. The names are in testdata too.
var configs = []struct {
	name   string
	config Config
	breaks string // what goes wrong, if anything
}{
	{"atomic", Safe(), ""},
	{"optimistic", with(func(c *Config) { c.Strategy = "optimistic" }), ""},
	{"pessimistic", with(func(c *Config) { c.Strategy = "pessimistic" }), ""},
	{"naive", with(func(c *Config) { c.Strategy = "naive" }), WrongBalance},
	{"without dedup", with(func(c *Config) { c.Dedup = false }), DoubleCharge},
	{"without idempotency", with(func(c *Config) { c.Idempotency = false }), DoubleCharge},
	{"without outbox", with(func(c *Config) { c.Outbox = false }), StuckPayment},
	{"atomic, many sessions", with(func(c *Config) { c.ManySessions = true }), ""},
	{"optimistic, many sessions", with(func(c *Config) { c.ManySessions, c.Strategy = true, "optimistic" }), ""},
	{"pessimistic, many sessions", with(func(c *Config) { c.ManySessions, c.Strategy = true, "pessimistic" }), ""},
	{"naive, many sessions", with(func(c *Config) { c.ManySessions, c.Strategy = true, "naive" }), WrongBalance},
}

func play(t *testing.T, u Universe, c Config, o Options) Result {
	t.Helper()
	r := Run(t, u, c, o)
	if r.Broken != "" {
		t.Fatalf("%v", r)
	}
	return r
}

// The fingerprints are the same on Linux and in WebAssembly, where CI runs this test too.
func TestSameSeedSameHistory(t *testing.T) {
	const file, seeds = "testdata/fingerprints.json", 40
	got := map[string]string{}
	for _, c := range configs {
		all := uint64(0)
		for seed := range uint64(seeds) {
			a, b := play(t, Born(seed), c.config, Options{Record: true}), play(t, Born(seed), c.config, Options{Record: true})
			if a.Fingerprint != b.Fingerprint || a.final != b.final || !reflect.DeepEqual(a.Trace, b.Trace) {
				t.Fatalf("%s: seed %d gave two histories\n%s", c.name, seed, different(a, b))
			}
			all += a.Fingerprint
		}
		got[c.name] = fmt.Sprintf("%016x", all)
	}
	want := map[string]string{}
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &want); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		now, _ := json.MarshalIndent(got, "", "  ")
		t.Errorf(`the seeds give other histories than before.

That is right after a change to the services, to this package, to pgx or to Go
(this is %s): links that people shared stop giving their case. If the other
tests pass, write this in %s. If nothing changed, chance got in somewhere.

%s`, runtime.Version(), file, now)
	}
}

func different(a, b Result) string {
	for i := range min(len(a.Trace), len(b.Trace)) {
		if !reflect.DeepEqual(a.Trace[i], b.Trace[i]) {
			return fmt.Sprintf("%+v\n%+v", a.Trace[i], b.Trace[i])
		}
	}
	return a.final + b.final
}

func TestEverythingOn(t *testing.T) {
	for _, c := range configs {
		if c.breaks != "" {
			continue
		}
		t.Run(c.name, func(t *testing.T) {
			for seed := range uint64(*universes) {
				if r := play(t, Born(seed), c.config, Options{}); len(r.Violations) > 0 {
					small, _ := Shrink(t, r.Universe, c.config, r.Violations[0].Kind)
					t.Fatalf("%v\n%s", r, story(play(t, small, c.config, Options{Record: true})))
				}
			}
		})
	}
}

// Each protection that is taken away breaks something, the case becomes small,
// and the same universe is fine with the protection back.
func TestEachProtection(t *testing.T) {
	for _, c := range configs {
		if c.breaks == "" {
			continue
		}
		t.Run(c.name, func(t *testing.T) {
			found := broken(t, c.config, c.breaks)
			small, runs := Shrink(t, found.Universe, c.config, c.breaks)
			r := play(t, small, c.config, Options{Record: true})
			t.Logf("seed %d, %d steps, became %d steps in %d runs\n%s", small.Seed, found.Steps, r.Steps, runs, story(r))
			if !r.Has(c.breaks) || r.Steps > found.Steps || len(small.Faults) > 2 {
				t.Errorf("not a small case: %v", r)
			}
			if r := play(t, small, Safe(), Options{}); len(r.Violations) > 0 {
				t.Errorf("with every protection: %v", r)
			}
		})
	}
}

// broken is the first universe that goes wrong in this way.
func broken(t *testing.T, c Config, kind string) Result {
	t.Helper()
	for seed := range uint64(1000) {
		if r := play(t, Born(seed), c, Options{}); r.Has(kind) {
			return r
		}
	}
	t.Fatalf("no %s in 1000 universes", kind)
	return Result{}
}

func story(r Result) string {
	var b strings.Builder
	for _, s := range r.Trace {
		fmt.Fprintf(&b, "%3d %7.3fs %-10s %-8s %-6s %s", s.N, s.At, s.Pod, s.Kind, s.Fault, s.What)
		for _, f := range s.Facts {
			fmt.Fprintf(&b, "\n%35s%s %s %s%s %d", "", f.Kind, f.Payment, f.Account, f.Text, f.Amount)
		}
		b.WriteString("\n")
	}
	return b.String()
}

func TestUnknownStatement(t *testing.T) {
	sql := fold(`select id, kind, balance, version from ledger.accounts where id = $1`)
	known := statements[sql]
	delete(statements, sql)
	written.Clear()
	defer func() { statements[sql] = known; written.Clear() }()
	r := Run(t, Born(1), with(func(c *Config) { c.Strategy = "naive" }), Options{})
	if !strings.Contains(r.Broken, sql) {
		t.Errorf("a universe with a statement that the double does not know: %v", r)
	}
}

// A film of a case has the line of code and the SQL of each step.
func TestTrace(t *testing.T) {
	r := play(t, Universe{Seed: 1, Orders: Born(1).Orders[:1]}, Safe(), Options{Record: true})
	files := map[string]bool{}
	for _, s := range r.Trace {
		if s.Kind != "db" {
			continue
		}
		if len(s.SQL) == 0 || len(s.Stack) == 0 {
			t.Fatalf("no SQL or no code: %+v", s)
		}
		for _, p := range s.Stack {
			files[p.File] = true
			if _, err := os.Stat("../../" + p.File); err != nil {
				t.Error(err)
			}
		}
	}
	for _, f := range []string{"internal/payments/api/create.go", "internal/ledger/atomic.go", "internal/outbox/relay.go", "internal/payments/processor/processor.go"} {
		if !files[f] {
			t.Errorf("%s is not in the trace: %v", f, files)
		}
	}
}
