// Package rules evaluates alerting and recording rules written like those of
// Prometheus: a PromQL expression, how long it must hold, labels and
// annotations.
package rules

import (
	"bytes"
	"context"
	_ "embed" // for the default rules
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"go.yaml.in/yaml/v3"
)

// Default are the rules of the platform.
//
//go:embed default.yaml
var Default []byte

// File is a rules file. The format is a subset of the one Prometheus reads.
type File struct {
	Groups []GroupSpec `yaml:"groups"`
}

// GroupSpec is evaluated in order, so a rule can use the ones above it.
type GroupSpec struct {
	Name     string         `yaml:"name"`
	Interval model.Duration `yaml:"interval,omitempty"`
	Rules    []Spec         `yaml:"rules"`
}

// Spec is one rule: Alert or Record is set, never both.
type Spec struct {
	Alert         string            `yaml:"alert,omitempty"`
	Record        string            `yaml:"record,omitempty"`
	Expr          string            `yaml:"expr"`
	For           model.Duration    `yaml:"for,omitempty"`
	KeepFiringFor model.Duration    `yaml:"keep_firing_for,omitempty"`
	Labels        map[string]string `yaml:"labels,omitempty"`
	Annotations   map[string]string `yaml:"annotations,omitempty"`
}

// State of an alert.
type State string

// States, from calm to worst.
const (
	Inactive State = "inactive"
	Pending  State = "pending" // the condition holds, but not for long enough
	Firing   State = "firing"
)

// Alert is one label set for which a condition holds. The JSON is the one of
// the Prometheus API.
type Alert struct {
	Labels      labels.Labels     `json:"labels"`
	Annotations map[string]string `json:"annotations"`
	State       State             `json:"state"`
	ActiveAt    time.Time         `json:"activeAt"`
	Value       string            `json:"value"`

	value    float64
	lastTrue time.Time
}

// Query evaluates an expression at an instant.
type Query func(ctx context.Context, expr string, at time.Time) (promql.Vector, error)

// Write stores a value computed by a rule.
type Write func(l labels.Labels, at time.Time, v float64)

type rule struct {
	Spec
	templates map[string]template
	active    map[uint64]*Alert
	written   map[uint64]labels.Labels // series of the last evaluation

	err  error
	last time.Time
	took time.Duration
}

type group struct {
	GroupSpec
	rules []*rule
	last  time.Time
	took  time.Duration
}

// Engine keeps the state of the rules between evaluations.
type Engine struct {
	query Query
	write Write

	mu     sync.Mutex
	groups []*group
}

const defaultInterval = 10 * time.Second

// Load parses rules. Any mistake refuses the whole file, with the name of the
// rule at fault.
func Load(data []byte, query Query, write Write) (*Engine, error) {
	var f File
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("rules: %w", err)
	}
	e := &Engine{query: query, write: write}
	promql := parser.NewParser(parser.Options{})
	names := map[string]bool{}
	for _, spec := range f.Groups {
		if spec.Name == "" || names[spec.Name] {
			return nil, fmt.Errorf("rules: group name %q is empty or repeated", spec.Name)
		}
		names[spec.Name] = true
		if spec.Interval == 0 {
			spec.Interval = model.Duration(defaultInterval)
		}
		g := &group{GroupSpec: spec}
		for i, s := range spec.Rules {
			r := &rule{Spec: s, templates: map[string]template{}, active: map[uint64]*Alert{}}
			if err := r.check(promql); err != nil {
				return nil, fmt.Errorf("rules: group %s, rule %d %s%s: %w", spec.Name, i+1, s.Alert, s.Record, err)
			}
			g.rules = append(g.rules, r)
		}
		e.groups = append(e.groups, g)
	}
	return e, nil
}

func (r *rule) check(p parser.Parser) error {
	if (r.Alert == "") == (r.Record == "") {
		return errors.New("needs either alert or record")
	}
	if r.Record != "" && (r.For != 0 || r.KeepFiringFor != 0 || len(r.Annotations) > 0) {
		return errors.New("for, keep_firing_for and annotations are only for alerts")
	}
	if r.Record != "" && !model.LegacyValidation.IsValidMetricName(r.Record) {
		return fmt.Errorf("%q is not a metric name", r.Record)
	}
	expr, err := p.ParseExpr(r.Expr)
	if err != nil {
		return err
	}
	if t := expr.Type(); t != parser.ValueTypeVector && t != parser.ValueTypeScalar {
		return fmt.Errorf("the expression gives a %s, not an instant vector", t)
	}
	for k := range r.Labels {
		if !model.LegacyValidation.IsValidLabelName(k) || k == model.MetricNameLabel {
			return fmt.Errorf("%q is not a label name", k)
		}
	}
	for k, text := range r.Annotations {
		if r.templates[k], err = parseTemplate(text); err != nil {
			return fmt.Errorf("annotation %s: %w", k, err)
		}
	}
	return nil
}

// Tick evaluates the groups whose interval has passed. The owner calls it
// often, about once a second.
func (e *Engine) Tick(ctx context.Context, now time.Time) {
	e.mu.Lock()
	groups := e.groups
	e.mu.Unlock()
	for _, g := range groups {
		if now.Sub(g.last) < time.Duration(g.Interval) {
			continue
		}
		start := time.Now()
		for _, r := range g.rules {
			e.eval(ctx, r, now)
		}
		e.mu.Lock()
		g.last, g.took = now, time.Since(start)
		e.mu.Unlock()
	}
}

func (e *Engine) eval(ctx context.Context, r *rule, now time.Time) {
	start := time.Now()
	// The query runs without the lock: reading the alerts never waits for it.
	vec, err := e.query(ctx, r.Expr, now)
	e.mu.Lock()
	defer e.mu.Unlock()
	r.last, r.err, r.took = now, err, time.Since(start)
	if err != nil {
		return // keep the last known state: a failed query proves nothing
	}
	written := make(map[uint64]labels.Labels, len(vec))
	write := func(l labels.Labels, v float64) {
		written[l.Hash()] = l
		e.write(l, now, v)
	}
	if r.Record != "" {
		for _, s := range vec {
			write(r.labels(s.Metric, model.MetricNameLabel, r.Record), s.F)
		}
	} else {
		r.update(vec, now)
		for _, a := range r.active {
			b := labels.NewBuilder(a.Labels)
			write(b.Set(model.MetricNameLabel, "ALERTS").Set("alertstate", string(a.State)).Labels(), 1)
		}
	}
	// What is not there any more ends now. Without a marker its last value would
	// count for some minutes: an alert that is over would still look firing.
	for id, l := range r.written {
		if _, still := written[id]; !still {
			e.write(l, now, math.Float64frombits(value.StaleNaN))
		}
	}
	r.written = written
}

// labels are those of the result, plus those of the rule, plus its name.
func (r *rule) labels(metric labels.Labels, name, value string) labels.Labels {
	b := labels.NewBuilder(metric).Del(model.MetricNameLabel)
	for k, v := range r.Labels {
		b.Set(k, v)
	}
	return b.Set(name, value).Labels()
}

func (r *rule) update(vec promql.Vector, now time.Time) {
	for _, s := range vec {
		l := r.labels(s.Metric, labels.AlertName, r.Alert)
		a := r.active[l.Hash()]
		if a == nil {
			a = &Alert{Labels: l, State: Pending, ActiveAt: now}
			r.active[l.Hash()] = a
		}
		a.value, a.lastTrue = s.F, now
		a.Value = strconv.FormatFloat(s.F, 'g', -1, 64)
		a.Annotations = make(map[string]string, len(r.templates))
		for k, t := range r.templates {
			a.Annotations[k] = t.expand(s.Metric, s.F)
		}
	}
	for id, a := range r.active {
		switch holds := a.lastTrue.Equal(now); {
		case holds && a.State == Pending && now.Sub(a.ActiveAt) >= time.Duration(r.For):
			a.State = Firing
		case !holds && a.State == Firing && now.Sub(a.lastTrue) < time.Duration(r.KeepFiringFor):
			// Not again so soon: this avoids alerts that come and go.
		case !holds:
			delete(r.active, id)
		}
	}
}

func (r *rule) state() State {
	s := Inactive
	for _, a := range r.active {
		if a.State == Firing {
			return Firing
		}
		s = Pending
	}
	return s
}

func (r *rule) alerts() []Alert {
	out := []Alert{}
	for _, a := range r.active {
		out = append(out, *a)
	}
	slices.SortFunc(out, func(a, b Alert) int { return labels.Compare(a.Labels, b.Labels) })
	return out
}

// Alerts returns every alert that is pending or firing.
func (e *Engine) Alerts() []Alert {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := []Alert{}
	for _, g := range e.groups {
		for _, r := range g.rules {
			out = append(out, r.alerts()...)
		}
	}
	return out
}

// GroupStatus and RuleStatus have the JSON of /api/v1/rules in Prometheus.
type GroupStatus struct {
	Name           string       `json:"name"`
	File           string       `json:"file"`
	Interval       float64      `json:"interval"` // seconds
	Rules          []RuleStatus `json:"rules"`
	EvaluationTime float64      `json:"evaluationTime"`
	LastEvaluation time.Time    `json:"lastEvaluation"`
}

// RuleStatus is one rule with the result of its last evaluation.
type RuleStatus struct {
	State          State             `json:"state,omitempty"`
	Name           string            `json:"name"`
	Query          string            `json:"query"`
	Duration       float64           `json:"duration,omitempty"`      // seconds
	KeepFiringFor  float64           `json:"keepFiringFor,omitempty"` // seconds
	Labels         map[string]string `json:"labels"`
	Annotations    map[string]string `json:"annotations,omitempty"`
	Alerts         []Alert           `json:"alerts,omitempty"`
	Health         string            `json:"health"` // ok, err or unknown
	LastError      string            `json:"lastError,omitempty"`
	EvaluationTime float64           `json:"evaluationTime"`
	LastEvaluation time.Time         `json:"lastEvaluation"`
	Type           string            `json:"type"`
}

// Status describes all groups.
func (e *Engine) Status() []GroupStatus {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := []GroupStatus{}
	for _, g := range e.groups {
		gs := GroupStatus{Name: g.Name, File: "rules.yaml", Interval: time.Duration(g.Interval).Seconds(), Rules: []RuleStatus{},
			EvaluationTime: g.took.Seconds(), LastEvaluation: g.last}
		for _, r := range g.rules {
			rs := RuleStatus{Name: r.Record, Query: r.Expr, Labels: maps.Clone(r.Labels), Health: "ok", Type: "recording",
				EvaluationTime: r.took.Seconds(), LastEvaluation: r.last}
			if rs.Labels == nil {
				rs.Labels = map[string]string{}
			}
			if r.Alert != "" {
				rs.Name, rs.Type, rs.State, rs.Annotations, rs.Alerts = r.Alert, "alerting", r.state(), r.Annotations, r.alerts()
				rs.Duration, rs.KeepFiringFor = time.Duration(r.For).Seconds(), time.Duration(r.KeepFiringFor).Seconds()
			}
			switch {
			case r.err != nil:
				rs.Health, rs.LastError = "err", r.err.Error()
			case r.last.IsZero():
				rs.Health = "unknown"
			}
			gs.Rules = append(gs.Rules, rs)
		}
		out = append(out, gs)
	}
	return out
}

// template is the small part of the Prometheus template language that
// annotations need. The full one is text/template, which makes the linker keep
// every exported method in the binary.
type template []func(labels.Labels, float64) string

func parseTemplate(text string) (template, error) {
	var out template
	for text != "" {
		plain, rest, found := strings.Cut(text, "{{")
		out = append(out, func(labels.Labels, float64) string { return plain })
		if !found {
			break
		}
		action, after, closed := strings.Cut(rest, "}}")
		if !closed {
			return nil, errors.New("{{ without }}")
		}
		text = after
		action = strings.TrimSpace(action)
		switch name, isLabel := strings.CutPrefix(action, "$labels."); {
		case isLabel && model.LegacyValidation.IsValidLabelName(name):
			out = append(out, func(l labels.Labels, _ float64) string { return l.Get(name) })
		case action == "$value":
			out = append(out, func(_ labels.Labels, v float64) string { return formatValue(v) })
		case action == "$value | humanizePercentage":
			out = append(out, func(_ labels.Labels, v float64) string { return fmt.Sprintf("%.4g%%", v*100) })
		case action == "$value | humanizeDuration":
			out = append(out, func(_ labels.Labels, v float64) string { return seconds(v) })
		default:
			return nil, fmt.Errorf("{{ %s }} is not supported: use $value, $labels.<name>, humanizePercentage or humanizeDuration", action)
		}
	}
	return out, nil
}

func (t template) expand(l labels.Labels, v float64) string {
	var b strings.Builder
	for _, part := range t {
		b.WriteString(part(l, v))
	}
	return b.String()
}

func formatValue(v float64) string { return fmt.Sprintf("%.4g", v) }

func seconds(v float64) string {
	if math.IsNaN(v) || math.Abs(v) > math.MaxInt64/1e9 {
		return formatValue(v) + "s"
	}
	d := time.Duration(v * float64(time.Second))
	switch {
	case d.Abs() < time.Second:
		return d.Round(time.Microsecond).String()
	case d.Abs() < time.Minute:
		return d.Round(time.Millisecond).String()
	default:
		return d.Round(time.Second).String()
	}
}
