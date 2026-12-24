package telemetry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/util/annotations"
)

const (
	maxPoints      = 11_000 // per series, the limit of Prometheus
	maxForm        = 1 << 20
	clientLeftCode = 499
)

// apiError has the error types of the Prometheus HTTP API.
type apiError struct {
	kind string
	code int
	err  error
}

func badData(err error) *apiError { return &apiError{"bad_data", http.StatusBadRequest, err} }

func execError(err error) *apiError {
	var canceled promql.ErrQueryCanceled
	var timeout promql.ErrQueryTimeout
	switch {
	case errors.As(err, &canceled), errors.Is(err, context.Canceled):
		return &apiError{"canceled", clientLeftCode, err}
	case errors.As(err, &timeout), errors.Is(err, context.DeadlineExceeded):
		return &apiError{"timeout", http.StatusServiceUnavailable, err}
	default:
		return &apiError{"execution", http.StatusUnprocessableEntity, err}
	}
}

type notes struct{ warnings, infos []string }

// prometheus wraps a handler in the envelope every answer of the API has.
func (s *Server) prometheus(h func(r *http.Request) (any, notes, *apiError)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, maxForm)
		var data any
		var n notes
		var fail *apiError
		if err := r.ParseForm(); err != nil {
			fail = badData(err)
		} else {
			data, n, fail = h(r)
		}
		if fail != nil {
			writeJSON(w, fail.code, map[string]any{"status": "error", "errorType": fail.kind, "error": fail.err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, struct {
			Status   string   `json:"status"`
			Data     any      `json:"data"`
			Warnings []string `json:"warnings,omitempty"`
			Infos    []string `json:"infos,omitempty"`
		}{"success", data, n.warnings, n.infos})
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	body, err := json.Marshal(v)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(body)
}

func parseTime(text string) (time.Time, error) {
	if f, err := strconv.ParseFloat(text, 64); err == nil && !math.IsNaN(f) && math.Abs(f) < math.MaxInt64/1e9 {
		sec, frac := math.Modf(f)
		return time.Unix(int64(sec), int64(math.Round(frac*1e3))*1e6), nil
	}
	if t, err := time.Parse(time.RFC3339Nano, text); err == nil {
		return t, nil
	}
	return time.Time{}, fmt.Errorf("%q is neither Unix seconds nor RFC 3339", text)
}

func timeParam(r *http.Request, name string, fallback time.Time) (time.Time, error) {
	text := r.FormValue(name)
	if text == "" {
		return fallback, nil
	}
	t, err := parseTime(text)
	if err != nil {
		return t, fmt.Errorf("invalid parameter %q: %w", name, err)
	}
	return t, nil
}

func parseDuration(text string) (time.Duration, error) {
	if f, err := strconv.ParseFloat(text, 64); err == nil && math.Abs(f) < math.MaxInt64/1e9 {
		return time.Duration(f * float64(time.Second)), nil
	}
	d, err := model.ParseDuration(text)
	return time.Duration(d), err
}

// run executes a query when there is a free slot. Everything shares one thread
// in the browser, and a burst of dashboards must not stop ingestion.
func (s *Server) run(r *http.Request, build func(context.Context) (promql.Query, error)) (any, notes, *apiError) {
	ctx, cancel := context.WithTimeout(r.Context(), queryTimeout)
	defer cancel()
	select {
	case s.querying <- struct{}{}:
		defer func() { <-s.querying }()
	case <-ctx.Done():
		return nil, notes{}, execError(ctx.Err())
	}
	q, err := build(ctx)
	if err != nil {
		return nil, notes{}, badData(err)
	}
	defer q.Close()
	res := q.Exec(ctx)
	if res.Err != nil {
		return nil, notes{}, execError(res.Err)
	}
	n := describe(res.Warnings, r.FormValue("query"))
	// The result is encoded here because Close recycles its memory.
	return struct {
		Type   parser.ValueType `json:"resultType"`
		Result json.RawMessage  `json:"result"`
	}{res.Value.Type(), encodeValue(res.Value)}, n, nil
}

func describe(a annotations.Annotations, query string) notes {
	warnings, infos := a.AsStrings(query, 10, 10)
	return notes{warnings, infos}
}

func (s *Server) instantQuery(r *http.Request) (any, notes, *apiError) {
	at, err := timeParam(r, "time", s.cfg.Now())
	if err != nil {
		return nil, notes{}, badData(err)
	}
	return s.run(r, func(ctx context.Context) (promql.Query, error) {
		return s.engine.NewInstantQuery(ctx, s.series, nil, r.FormValue("query"), at)
	})
}

func (s *Server) rangeQuery(r *http.Request) (any, notes, *apiError) {
	start, err := parseTime(r.FormValue("start"))
	if err != nil {
		return nil, notes{}, badData(fmt.Errorf("invalid parameter \"start\": %w", err))
	}
	end, err := parseTime(r.FormValue("end"))
	if err != nil {
		return nil, notes{}, badData(fmt.Errorf("invalid parameter \"end\": %w", err))
	}
	step, err := parseDuration(r.FormValue("step"))
	switch {
	case err != nil:
		return nil, notes{}, badData(fmt.Errorf("invalid parameter \"step\": %w", err))
	case step <= 0:
		return nil, notes{}, badData(errors.New("invalid parameter \"step\": must be positive"))
	case end.Before(start):
		return nil, notes{}, badData(errors.New("invalid parameter \"end\": before start"))
	case end.Sub(start)/step > maxPoints:
		return nil, notes{}, badData(fmt.Errorf("more than %d points per series: use a longer step", maxPoints))
	}
	return s.run(r, func(ctx context.Context) (promql.Query, error) {
		return s.engine.NewRangeQuery(ctx, s.series, nil, r.FormValue("query"), start, end, step)
	})
}

// encodeValue writes a result in the format of the API. The MarshalJSON methods
// of promql give the same text, but call the generic encoder once per point.
func encodeValue(v parser.Value) json.RawMessage {
	b := []byte{}
	list := func(n int, each func(int)) {
		b = append(b, '[')
		for i := range n {
			if i > 0 {
				b = append(b, ',')
			}
			each(i)
		}
		b = append(b, ']')
	}
	metric := func(l labels.Labels) {
		b = append(b, `{"metric":`...)
		text, _ := l.MarshalJSON() // text pairs always encode
		b = append(b, text...)
	}
	switch v := v.(type) {
	case promql.Vector:
		list(len(v), func(i int) {
			metric(v[i].Metric)
			b = append(b, `,"value":`...)
			b = appendPoint(b, v[i].T, v[i].F)
			b = append(b, '}')
		})
	case promql.Matrix:
		list(len(v), func(i int) {
			metric(v[i].Metric)
			b = append(b, `,"values":`...)
			list(len(v[i].Floats), func(j int) { b = appendPoint(b, v[i].Floats[j].T, v[i].Floats[j].F) })
			b = append(b, '}')
		})
	case promql.Scalar:
		b = appendPoint(b, v.T, v.V)
	case promql.String:
		b, _ = json.Marshal(v)
	}
	return b
}

func appendPoint(b []byte, t int64, v float64) []byte {
	b = append(b, '[')
	b = strconv.AppendFloat(b, float64(t)/1000, 'f', -1, 64)
	b = append(b, ',', '"')
	b = strconv.AppendFloat(b, v, 'f', -1, 64)
	return append(b, '"', ']')
}

// scope is what the endpoints about series have in common.
type scope struct {
	start, end time.Time
	querier    storage.Querier
	matchers   [][]*labels.Matcher
	hints      storage.LabelHints
}

func (s *Server) scope(r *http.Request) (sc scope, err error) {
	if sc.start, err = timeParam(r, "start", time.UnixMilli(0)); err != nil {
		return sc, err
	}
	if sc.end, err = timeParam(r, "end", time.UnixMilli(math.MaxInt64)); err != nil {
		return sc, err
	}
	if text := r.FormValue("limit"); text != "" {
		if sc.hints.Limit, err = strconv.Atoi(text); err != nil || sc.hints.Limit < 0 {
			return sc, fmt.Errorf("invalid parameter \"limit\": %q", text)
		}
	}
	for _, text := range r.Form["match[]"] {
		m, err := s.parser.ParseMetricSelector(text)
		if err != nil {
			return sc, fmt.Errorf("invalid parameter \"match[]\": %w", err)
		}
		sc.matchers = append(sc.matchers, m)
	}
	sc.querier, err = s.series.Querier(sc.start.UnixMilli(), sc.end.UnixMilli())
	return sc, err
}

// union merges the sorted results of one call per selector, or of a single
// call without selectors.
func (sc *scope) union(call func(m []*labels.Matcher) ([]string, annotations.Annotations, error)) (any, notes, *apiError) {
	if len(sc.matchers) == 0 {
		sc.matchers = [][]*labels.Matcher{nil}
	}
	seen := map[string]bool{}
	out := []string{}
	for _, m := range sc.matchers {
		list, _, err := call(m)
		if err != nil {
			return nil, notes{}, execError(err)
		}
		for _, v := range list {
			if !seen[v] {
				seen[v] = true
				out = append(out, v)
			}
		}
	}
	slices.Sort(out)
	if n := sc.hints.Limit; n > 0 && len(out) > n {
		out = out[:n]
	}
	return out, notes{}, nil
}

func (s *Server) labelNames(r *http.Request) (any, notes, *apiError) {
	sc, err := s.scope(r)
	if err != nil {
		return nil, notes{}, badData(err)
	}
	return sc.union(func(m []*labels.Matcher) ([]string, annotations.Annotations, error) {
		return sc.querier.LabelNames(r.Context(), &sc.hints, m...)
	})
}

func (s *Server) labelValues(r *http.Request) (any, notes, *apiError) {
	name := r.PathValue("name")
	if !model.UTF8Validation.IsValidLabelName(name) {
		return nil, notes{}, badData(fmt.Errorf("invalid label name: %q", name))
	}
	sc, err := s.scope(r)
	if err != nil {
		return nil, notes{}, badData(err)
	}
	return sc.union(func(m []*labels.Matcher) ([]string, annotations.Annotations, error) {
		return sc.querier.LabelValues(r.Context(), name, &sc.hints, m...)
	})
}

func (s *Server) seriesLabels(r *http.Request) (any, notes, *apiError) {
	sc, err := s.scope(r)
	if err == nil && len(sc.matchers) == 0 {
		err = errors.New("no match[] parameter provided")
	}
	if err != nil {
		return nil, notes{}, badData(err)
	}
	out := []labels.Labels{}
	seen := map[uint64]bool{}
	for _, m := range sc.matchers {
		set := sc.querier.Select(r.Context(), true, nil, m...)
		for set.Next() {
			if l := set.At().Labels(); !seen[l.Hash()] && (sc.hints.Limit == 0 || len(out) < sc.hints.Limit) {
				seen[l.Hash()] = true
				out = append(out, l)
			}
		}
		if set.Err() != nil {
			return nil, notes{}, execError(set.Err())
		}
	}
	return out, notes{}, nil
}

// exemplars answers with traces that can still be opened, so a click on a
// latency bucket never leads nowhere.
func (s *Server) exemplars(r *http.Request) (any, notes, *apiError) {
	sc, err := s.scope(r)
	if err != nil {
		return nil, notes{}, badData(err)
	}
	expr, err := s.parser.ParseExpr(r.FormValue("query"))
	if err != nil {
		return nil, notes{}, badData(err)
	}
	return s.series.Exemplars(sc.start.UnixMilli(), sc.end.UnixMilli(), s.traces.Has, parser.ExtractSelectors(expr)...), notes{}, nil
}

func (s *Server) metadata(r *http.Request) (any, notes, *apiError) {
	out := map[string]any{}
	for name, m := range s.writer.Metadata() {
		if want := r.FormValue("metric"); want == "" || want == name {
			out[name] = []any{m}
		}
	}
	return out, notes{}, nil
}

func (s *Server) alerts(*http.Request) (any, notes, *apiError) {
	return map[string]any{"alerts": s.rules.Alerts()}, notes{}, nil
}

func (s *Server) ruleGroups(*http.Request) (any, notes, *apiError) {
	return map[string]any{"groups": s.rules.Status()}, notes{}, nil
}
