package telemetry

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/logs"
	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/model"
	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/traces"
)

const (
	defaultLimit = 100
	maxLimit     = 1_000
)

func fail(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

func limitParam(r *http.Request) (int, error) {
	text := r.FormValue("limit")
	if text == "" {
		return defaultLimit, nil
	}
	n, err := strconv.Atoi(text)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("limit: want a positive number, got %q", text)
	}
	return min(n, maxLimit), nil
}

func (s *Server) findTraces(w http.ResponseWriter, r *http.Request) {
	f := traces.Filter{Service: r.FormValue("service")}
	var err error
	if f.Limit, err = limitParam(r); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	if text := r.FormValue("min_duration_ms"); text != "" {
		ms, err := strconv.ParseFloat(text, 64)
		if err != nil || !(ms >= 0 && ms < 1e12) {
			fail(w, http.StatusBadRequest, fmt.Errorf("min_duration_ms: want a number, got %q", text))
			return
		}
		f.MinDuration = time.Duration(ms * float64(time.Millisecond))
	}
	if text := r.FormValue("error"); text != "" {
		yes, err := strconv.ParseBool(text)
		if err != nil {
			fail(w, http.StatusBadRequest, fmt.Errorf("error: want true or false, got %q", text))
			return
		}
		f.Error = &yes
	}
	writeJSON(w, http.StatusOK, map[string]any{"traces": s.traces.Find(f)})
}

func (s *Server) getTrace(w http.ResponseWriter, r *http.Request) {
	id, err := model.TraceID(r.PathValue("id"))
	if err != nil {
		fail(w, http.StatusBadRequest, fmt.Errorf("trace id: want 32 hexadecimal digits, got %q", r.PathValue("id")))
		return
	}
	t, ok := s.traces.Get(id)
	if !ok {
		fail(w, http.StatusNotFound, errors.New("trace not found: it was sampled out, it made room for others, or it never came"))
		return
	}
	writeJSON(w, http.StatusOK, t)
}

func (s *Server) findLogs(w http.ResponseWriter, r *http.Request) {
	f := logs.Filter{Service: r.FormValue("service")}
	var err error
	if f.Limit, err = limitParam(r); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	if text := r.FormValue("trace_id"); text != "" {
		if f.TraceID, err = model.TraceID(text); err != nil {
			fail(w, http.StatusBadRequest, fmt.Errorf("trace_id: want 32 hexadecimal digits, got %q", text))
			return
		}
	}
	if text := r.FormValue("severity"); text != "" {
		var ok bool
		if f.MinSeverity, ok = model.SeverityNumber(text); !ok {
			fail(w, http.StatusBadRequest, fmt.Errorf("severity: want trace, debug, info, warn, error or fatal, got %q", text))
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"logs": s.logs.Find(f)})
}

// Edge is a connection of the service map during the window asked for.
type Edge struct {
	Caller      string   `json:"caller"`
	Callee      string   `json:"callee"`
	Type        string   `json:"type"`                  // request, queue, database, external or async
	Destination string   `json:"destination,omitempty"` // subject, for a queue
	Rate        float64  `json:"rate"`                  // per second
	ErrorRatio  float64  `json:"error_ratio"`           // 0 to 1
	P95         *float64 `json:"p95_ms"`                // time the callee took
	WaitP95     *float64 `json:"wait_p95_ms,omitempty"` // time in the queue
}

// Node is a service, or something a service talks to.
type Node struct {
	Name string `json:"name"`
	Type string `json:"type"` // service, user, database or external
}

var edgeTypes = map[string]string{traces.Request: "request", traces.Queue: "queue", traces.Database: "database", traces.Virtual: "external", traces.Async: "async"}

// graph answers with the service map. The numbers come from the metrics the
// traces produced, so the same PromQL works in a dashboard or an alert.
func (s *Server) graph(w http.ResponseWriter, r *http.Request) {
	window := 5 * time.Minute
	if text := r.FormValue("window"); text != "" {
		d, err := parseDuration(text)
		if err != nil || d < 10*time.Second || d > s.cfg.Retention && s.cfg.Retention > 0 {
			fail(w, http.StatusBadRequest, fmt.Errorf("window: want a duration from 10s to the retention, got %q", text))
			return
		}
		window = d
	}
	ctx, done, err := s.admit(r.Context())
	if err != nil {
		fail(w, http.StatusServiceUnavailable, err)
		return
	}
	defer done()
	edges, err := s.edges(ctx, window)
	if err != nil {
		code := http.StatusInternalServerError
		if ctx.Err() != nil { // its time is over
			code = http.StatusServiceUnavailable
		}
		fail(w, code, err)
		return
	}
	nodes := []Node{}
	add := func(name, kind string) {
		i := slices.IndexFunc(nodes, func(n Node) bool { return n.Name == name })
		switch {
		case i < 0:
			nodes = append(nodes, Node{name, kind})
		case kind == "service":
			nodes[i].Type = kind // it does send spans, only not for every call
		}
	}
	for _, e := range edges {
		caller, callee := "service", "service"
		if e.Caller == traces.User {
			caller = "user"
		}
		if e.Type == "database" || e.Type == "external" {
			callee = e.Type
		}
		add(e.Caller, caller)
		add(e.Callee, callee)
	}
	slices.SortFunc(nodes, func(a, b Node) int { return cmp.Compare(a.Name, b.Name) })
	writeJSON(w, http.StatusOK, map[string]any{"window_s": window.Seconds(), "nodes": nodes, "edges": edges})
}

func (s *Server) edges(ctx context.Context, window time.Duration) ([]Edge, error) {
	found := map[string]*Edge{}
	now := s.cfg.Now()
	const by = "client, server, connection_type, messaging_destination_name"
	// The first query says which edges exist, the others add to them.
	for i, q := range []struct {
		expr string
		set  func(*Edge, float64)
	}{
		{`sum by (` + by + `) (rate(traces_service_graph_request_total[$w])) > 0`, func(e *Edge, v float64) { e.Rate = v }},
		{`sum by (` + by + `) (rate(traces_service_graph_request_failed_total[$w])) / sum by (` + by + `) (rate(traces_service_graph_request_total[$w]))`,
			func(e *Edge, v float64) { e.ErrorRatio = v }},
		{`histogram_quantile(0.95, sum by (le, ` + by + `) (rate(traces_service_graph_request_server_seconds_bucket[$w])))`,
			func(e *Edge, v float64) { v *= 1000; e.P95 = &v }},
		{`histogram_quantile(0.95, sum by (le, ` + by + `) (rate(traces_service_graph_request_messaging_system_seconds_bucket[$w])))`,
			func(e *Edge, v float64) { v *= 1000; e.WaitP95 = &v }},
	} {
		vec, err := s.vector(ctx, strings.ReplaceAll(q.expr, "$w", strconv.FormatInt(window.Milliseconds(), 10)+"ms"), now)
		if err != nil {
			return nil, err
		}
		for _, p := range vec {
			key := p.Metric.String()
			e := found[key]
			if e == nil && i == 0 {
				e = &Edge{Caller: p.Metric.Get("client"), Callee: p.Metric.Get("server"),
					Type: edgeTypes[p.Metric.Get("connection_type")], Destination: p.Metric.Get("messaging_destination_name")}
				found[key] = e
			}
			if e != nil && !math.IsNaN(p.F) {
				q.set(e, p.F)
			}
		}
	}
	out := []Edge{}
	for _, e := range found {
		out = append(out, *e)
	}
	slices.SortFunc(out, func(a, b Edge) int {
		return cmp.Or(cmp.Compare(a.Caller, b.Caller), cmp.Compare(a.Callee, b.Callee), cmp.Compare(a.Destination, b.Destination))
	})
	return out, nil
}
