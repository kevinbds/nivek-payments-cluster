package rules

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/promql"
)

var base = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

// fake answers every query with the same vector.
type fake struct {
	vec     promql.Vector
	err     error
	written map[string]float64
}

func (f *fake) query(context.Context, string, time.Time) (promql.Vector, error) { return f.vec, f.err }
func (f *fake) write(l labels.Labels, _ time.Time, v float64) {
	if f.written == nil {
		f.written = map[string]float64{}
	}
	f.written[l.String()] = v
}

func load(t *testing.T, f *fake, text string) *Engine {
	t.Helper()
	e, err := Load([]byte(text), f.query, f.write)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func sample(v float64, kv ...string) promql.Sample {
	return promql.Sample{Metric: labels.FromStrings(kv...), F: v}
}

const lagging = `
groups:
  - name: g
    interval: 1s
    rules:
      - alert: Lag
        expr: pending > 10
        for: 20s
        keep_firing_for: 10s
        labels: {severity: page}
        annotations: {summary: "{{ $labels.consumer }} has {{$value}}, {{ $value | humanizeDuration }}, {{ $value | humanizePercentage }}"}
`

func TestAlertGoesThroughItsStates(t *testing.T) {
	f := &fake{}
	e := load(t, f, lagging)
	step := func(second int, vec promql.Vector, want State) {
		t.Helper()
		f.vec = vec
		e.Tick(t.Context(), base.Add(time.Duration(second)*time.Second))
		if got := e.Status()[0].Rules[0].State; got != want {
			t.Fatalf("second %d: %s, want %s", second, got, want)
		}
	}
	bad := promql.Vector{sample(90, "__name__", "pending", "consumer", "ledger")}
	step(0, nil, Inactive)
	step(1, bad, Pending)
	step(15, bad, Pending)
	step(16, nil, Inactive) // it recovered in time: the clock starts again
	step(17, bad, Pending)
	step(36, bad, Pending)
	step(37, bad, Firing)

	alerts := e.Alerts()
	if len(alerts) != 1 || alerts[0].Labels.String() != `{alertname="Lag", consumer="ledger", severity="page"}` ||
		alerts[0].Annotations["summary"] != "ledger has 90, 1m30s, 9000%" || !alerts[0].ActiveAt.Equal(base.Add(17*time.Second)) {
		t.Errorf("%+v", alerts)
	}
	if f.written[`{__name__="ALERTS", alertname="Lag", alertstate="firing", consumer="ledger", severity="page"}`] != 1 {
		t.Errorf("%v", f.written)
	}
	step(40, nil, Firing) // keep_firing_for
	step(47, nil, Inactive)
	if len(e.Alerts()) != 0 {
		t.Error("the alert did not go away")
	}
}

func TestEachLabelSetIsItsOwnAlert(t *testing.T) {
	f := &fake{}
	e := load(t, f, lagging)
	a, b := sample(11, "consumer", "a"), sample(12, "consumer", "b")
	f.vec = promql.Vector{a}
	e.Tick(t.Context(), base)
	f.vec = promql.Vector{a, b}
	e.Tick(t.Context(), base.Add(20*time.Second))
	if got := e.Alerts(); len(got) != 2 || got[0].State != Firing || got[1].State != Pending {
		t.Errorf("%+v", got)
	}
}

func TestFailedQueryKeepsTheState(t *testing.T) {
	f := &fake{vec: promql.Vector{sample(11, "consumer", "a")}}
	e := load(t, f, lagging)
	e.Tick(t.Context(), base)
	e.Tick(t.Context(), base.Add(20*time.Second))
	f.err = errors.New("too many samples")
	e.Tick(t.Context(), base.Add(60*time.Second))
	r := e.Status()[0].Rules[0]
	if r.State != Firing || r.Health != "err" || r.LastError != "too many samples" {
		t.Errorf("%+v", r)
	}
}

func TestRecordingRule(t *testing.T) {
	f := &fake{vec: promql.Vector{sample(3, "__name__", "x", "job", "api")}}
	e := load(t, f, "groups: [{name: g, rules: [{record: 'job:x:sum', expr: x, labels: {team: core}}]}]")
	e.Tick(t.Context(), base)
	if f.written[`{__name__="job:x:sum", job="api", team="core"}`] != 3 {
		t.Errorf("%v", f.written)
	}
}

// PromQL sees what is true now, not what was true a moment ago.
func TestWhatEndedIsMarked(t *testing.T) {
	f := &fake{}
	current := func() string {
		var out []string
		for l, v := range f.written {
			if !value.IsStaleNaN(v) {
				out = append(out, l)
			}
		}
		slices.Sort(out)
		return strings.Join(out, " ")
	}
	e := load(t, f, lagging+`
      - record: worst
        expr: max(pending)
`)
	alert := func(consumer, state string) string {
		return `{__name__="ALERTS", alertname="Lag", alertstate="` + state + `", consumer="` + consumer + `", severity="page"}`
	}
	a, b := sample(11, "consumer", "a"), sample(12, "consumer", "b")
	for _, step := range []struct {
		second int
		vec    promql.Vector
		want   string
	}{
		{0, promql.Vector{a}, alert("a", "pending") + ` {__name__="worst", consumer="a"}`},
		{20, promql.Vector{a, b}, alert("a", "firing") + " " + alert("b", "pending") + ` {__name__="worst", consumer="a"} {__name__="worst", consumer="b"}`},
		{25, promql.Vector{b}, alert("a", "firing") + " " + alert("b", "pending") + ` {__name__="worst", consumer="b"}`}, // keep_firing_for
		{30, nil, ""},
		{31, promql.Vector{a}, alert("a", "pending") + ` {__name__="worst", consumer="a"}`},
	} {
		f.vec = step.vec
		e.Tick(t.Context(), base.Add(time.Duration(step.second)*time.Second))
		if got := current(); got != step.want {
			t.Errorf("second %d:\n got %s\nwant %s", step.second, got, step.want)
		}
	}
}

func TestMistakesAreRefusedWithTheRule(t *testing.T) {
	for name, tc := range map[string]struct{ text, want string }{
		"bad expression": {"groups: [{name: g, rules: [{alert: A, expr: 'sum('}]}]", "rule 1 A"},
		"range vector":   {"groups: [{name: g, rules: [{alert: A, expr: 'x[5m]'}]}]", "instant vector"},
		"both kinds":     {"groups: [{name: g, rules: [{alert: A, record: b, expr: x}]}]", "either"},
		"neither":        {"groups: [{name: g, rules: [{expr: x}]}]", "either"},
		"unknown field":  {"groups: [{name: g, rules: [{alert: A, expr: x, fro: 5m}]}]", "fro"},
		"bad label":      {"groups: [{name: g, rules: [{alert: A, expr: x, labels: {'a-b': c}}]}]", "a-b"},
		"template":       {"groups: [{name: g, rules: [{alert: A, expr: x, annotations: {s: '{{ query \"x\" }}'}}]}]", "not supported"},
		"open template":  {"groups: [{name: g, rules: [{alert: A, expr: x, annotations: {s: '{{ $value'}}]}]", "without"},
		"same group":     {"groups: [{name: g}, {name: g}]", "repeated"},
		"record for":     {"groups: [{name: g, rules: [{record: r, expr: x, for: 1m}]}]", "only for alerts"},
	} {
		if _, err := Load([]byte(tc.text), nil, nil); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestStatusIsJSON(t *testing.T) {
	e, err := Load(Default, (&fake{}).query, (&fake{}).write)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := json.Marshal(e.Status()); err != nil {
		t.Error(err)
	}
}
