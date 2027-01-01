package multiverse

import (
	"cmp"
	"slices"
	"strings"
	"testing"
)

// Shrink takes pieces out of a universe that fails until taking any other makes
// the failure go away. Each try runs the services from the start. It returns
// the small universe and how many times it ran them.
func Shrink(t *testing.T, u Universe, c Config, kind string) (Universe, int) {
	s := &shrinker{t: t, config: c, kind: kind, u: u}
	s.u.Faults = slices.SortedStableFunc(slices.Values(u.Faults), func(a, b Fault) int { return cmp.Compare(a.Step, b.Step) })
	for s.faults() || s.orders() || s.swaps() {
	}
	return s.u, s.runs
}

type shrinker struct {
	t      *testing.T
	config Config
	kind   string
	u      Universe // the smallest that fails
	runs   int
}

func (s *shrinker) run(u Universe, o Options) Result {
	s.runs++
	return Run(s.t, u, s.config, o)
}

// try keeps a universe that still fails.
func (s *shrinker) try(faults []Fault, orders []Order) bool {
	u := Universe{Seed: s.u.Seed, Orders: orders, Faults: faults}
	if !s.run(u, Options{}).Has(s.kind) {
		return false
	}
	s.u = u
	return true
}

func without[T any](list []T, from, to int) []T { return slices.Delete(slices.Clone(list), from, to) }

// faults drops halves, then quarters, and in the end one at a time. It returns whether anything left.
func (s *shrinker) faults() (less bool) {
	for size := max(len(s.u.Faults)/2, 1); size >= 1; size /= 2 {
		for i := 0; i+size <= len(s.u.Faults); {
			rest := without(s.u.Faults, i, i+size)
			if s.try(rest, s.u.Orders) || size == 1 && len(rest) > i && s.try(s.anchored(i), s.u.Orders) {
				less = true
				continue
			}
			i += size
		}
	}
	return less
}

// orders drops purchases from the end.
func (s *shrinker) orders() (less bool) {
	for i := len(s.u.Orders) - 1; i >= 0 && len(s.u.Orders) > 1; i-- {
		rest := without(s.u.Orders, i, i+1)
		// Everything else happens earlier now, and the faults have to move with it.
		for shift := range 2*stepsPerOrder + 1 {
			moved := slices.Clone(s.u.Faults)
			for j := range moved {
				moved[j].Step = max(0, moved[j].Step-shift)
			}
			if s.try(moved, rest) {
				less = true
				break
			}
		}
	}
	return less
}

// swaps makes the first in line the one who passes ahead, when that is enough.
func (s *shrinker) swaps() (less bool) {
	for i, f := range s.u.Faults {
		if f.Kind != Swap {
			continue
		}
		for arg := range f.Arg {
			faults := slices.Clone(s.u.Faults)
			faults[i].Arg = arg
			if s.try(faults, s.u.Orders) {
				less = true
				break
			}
		}
	}
	return less
}

// anchored drops fault i and keeps the next ones at the same moments of the
// history. Without i, "the ack of ledger-a" may be step 14 instead of 30.
func (s *shrinker) anchored(i int) []Fault {
	before := s.run(s.u, Options{Record: true}).Trace
	faults := slices.Clone(s.u.Faults[:i])
	for _, f := range s.u.Faults[i+1:] {
		at := slices.IndexFunc(before, func(p Step) bool { return p.N == f.Step+1 && p.Fault == f.Kind })
		if at >= 0 {
			same := func(p Step) bool { return p.moment() == before[at].moment() }
			nth := 0
			for _, p := range before[:at] {
				if same(p) {
					nth++
				}
			}
			now := s.run(Universe{Seed: s.u.Seed, Orders: s.u.Orders, Faults: faults}, Options{Record: true}).Trace
			for _, p := range now {
				if same(p) {
					f.Step = p.N - 1
					if nth--; nth < 0 {
						break
					}
				}
			}
		}
		faults = append(faults, f)
	}
	return faults
}

// moment is what the step was about, whether it happened or not.
func (p Step) moment() string { return strings.TrimPrefix(p.What, beforeWord) }
