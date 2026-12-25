package telemetry

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/series"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/util/annotations"
)

const (
	maxPoints = 11_000 // per series, the limit of Prometheus
	maxForm   = 1 << 20
	// Every operator puts the rest of an expression one level deeper, and the
	// parser does not look at the clock on its way down.
	maxExpression  = 8 << 10
	answerPiece    = 64 << 10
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

// endpoint writes its own answer when all goes well.
type endpoint func(w http.ResponseWriter, r *http.Request) *apiError

// ServeHTTP reads the parameters and gives an error the form of the API.
func (h endpoint) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxForm)
	var fail *apiError
	if err := r.ParseForm(); err != nil {
		fail = badData(err)
	} else {
		fail = h(w, r)
	}
	if fail != nil {
		writeJSON(w, fail.code, map[string]any{"status": "error", "errorType": fail.kind, "error": fail.err.Error()})
	}
}

// prometheus wraps a handler in the envelope every answer of the API has.
func prometheus(h func(r *http.Request) (any, *apiError)) endpoint {
	return func(w http.ResponseWriter, r *http.Request) *apiError {
		data, fail := h(r)
		if fail == nil {
			writeJSON(w, http.StatusOK, struct {
				Status string `json:"status"`
				Data   any    `json:"data"`
			}{"success", data})
		}
		return fail
	}
}

// admit waits for a free slot and starts the clock of a query. Everything shares
// one thread in the browser, and a burst of dashboards must not stop ingestion.
func (s *Server) admit(ctx context.Context) (_ context.Context, done func(), err error) {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	select {
	case s.querying <- struct{}{}:
		return ctx, func() { <-s.querying; cancel() }, nil
	case <-ctx.Done():
		cancel()
		return nil, nil, ctx.Err()
	}
}

// limited is for the endpoints that read series. The slot is theirs until the
// answer is written, because a waiting answer takes memory too.
func (s *Server) limited(h endpoint) endpoint {
	return func(w http.ResponseWriter, r *http.Request) *apiError {
		ctx, done, err := s.admit(r.Context())
		if err != nil {
			return execError(err)
		}
		defer done()
		return h(w, r.WithContext(ctx))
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

// query answers with the result of the expression that build prepares.
func (s *Server) query(build func(r *http.Request) (promql.Query, error)) endpoint {
	return s.limited(func(w http.ResponseWriter, r *http.Request) *apiError {
		q, err := build(r)
		if err != nil {
			return badData(err)
		}
		defer q.Close() // it recycles the memory of the result
		res := q.Exec(r.Context())
		if res.Err != nil {
			return execError(res.Err)
		}
		writeResult(w, res, r.FormValue("query"))
		return nil
	})
}

func expression(text string) (string, error) {
	if len(text) > maxExpression {
		return "", fmt.Errorf("the expression has %d bytes, at most %d are accepted", len(text), maxExpression)
	}
	return text, nil
}

func (s *Server) instantQuery(r *http.Request) (promql.Query, error) {
	at, err := timeParam(r, "time", s.cfg.Now())
	if err != nil {
		return nil, err
	}
	expr, err := expression(r.FormValue("query"))
	if err != nil {
		return nil, err
	}
	return s.engine.NewInstantQuery(r.Context(), s.series, nil, expr, at)
}

func (s *Server) rangeQuery(r *http.Request) (promql.Query, error) {
	start, err := parseTime(r.FormValue("start"))
	if err != nil {
		return nil, fmt.Errorf("invalid parameter \"start\": %w", err)
	}
	end, err := parseTime(r.FormValue("end"))
	if err != nil {
		return nil, fmt.Errorf("invalid parameter \"end\": %w", err)
	}
	step, err := parseDuration(r.FormValue("step"))
	switch {
	case err != nil:
		return nil, fmt.Errorf("invalid parameter \"step\": %w", err)
	case step <= 0:
		return nil, errors.New("invalid parameter \"step\": must be positive")
	case step < time.Millisecond: // the engine would round it to zero
		return nil, errors.New("invalid parameter \"step\": must be at least 1ms")
	case end.Before(start):
		return nil, errors.New("invalid parameter \"end\": before start")
	case end.Sub(start)/step > maxPoints:
		return nil, fmt.Errorf("more than %d points per series: use a longer step", maxPoints)
	}
	expr, err := expression(r.FormValue("query"))
	if err != nil {
		return nil, err
	}
	return s.engine.NewRangeQuery(r.Context(), s.series, nil, expr, start, end, step)
}

// writeResult sends a result in pieces. The whole text of a large one takes
// several times the memory of its samples, and the pod has no room for that.
func writeResult(w http.ResponseWriter, res *promql.Result, query string) {
	w.Header().Set("Content-Type", "application/json")
	b := fmt.Appendf(nil, `{"status":"success","data":{"resultType":%q,"result":`, res.Value.Type())
	b = append(encodeValue(w, b, res.Value), '}')
	warnings, infos := res.Warnings.AsStrings(query, 10, 10)
	for _, n := range []struct {
		name string
		list []string
	}{{"warnings", warnings}, {"infos", infos}} {
		if len(n.list) > 0 {
			text, _ := json.Marshal(n.list) // text always encodes
			b = append(fmt.Appendf(b, `,%q:`, n.name), text...)
		}
	}
	_, _ = w.Write(append(b, '}'))
}

// encodeValue appends a result to b in the format of the API, and moves what it
// has to w from time to time. The MarshalJSON methods of promql give the same
// text, but call the generic encoder once per point.
func encodeValue(w io.Writer, b []byte, v parser.Value) []byte {
	list := func(n int, each func(int)) {
		b = append(b, '[')
		for i := range n {
			if i > 0 {
				b = append(b, ',')
			}
			each(i)
			if len(b) >= answerPiece {
				_, _ = w.Write(b)
				b = b[:0]
			}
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
		text, _ := json.Marshal(v)
		b = append(b, text...)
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
		text, err := expression(text)
		if err != nil {
			return sc, err
		}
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
func (sc *scope) union(ctx context.Context, call func(m []*labels.Matcher) ([]string, annotations.Annotations, error)) (any, *apiError) {
	if len(sc.matchers) == 0 {
		sc.matchers = [][]*labels.Matcher{nil}
	}
	seen := map[string]bool{}
	out := []string{}
	for _, m := range sc.matchers {
		list, _, err := call(m)
		if err = cmp.Or(err, ctx.Err()); err != nil {
			return nil, execError(err)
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
	return out, nil
}

func (s *Server) labelNames(r *http.Request) (any, *apiError) {
	sc, err := s.scope(r)
	if err != nil {
		return nil, badData(err)
	}
	return sc.union(r.Context(), func(m []*labels.Matcher) ([]string, annotations.Annotations, error) {
		return sc.querier.LabelNames(r.Context(), &sc.hints, m...)
	})
}

func (s *Server) labelValues(r *http.Request) (any, *apiError) {
	name := r.PathValue("name")
	if !model.UTF8Validation.IsValidLabelName(name) {
		return nil, badData(fmt.Errorf("invalid label name: %q", name))
	}
	sc, err := s.scope(r)
	if err != nil {
		return nil, badData(err)
	}
	return sc.union(r.Context(), func(m []*labels.Matcher) ([]string, annotations.Annotations, error) {
		return sc.querier.LabelValues(r.Context(), name, &sc.hints, m...)
	})
}

func (s *Server) seriesLabels(r *http.Request) (any, *apiError) {
	sc, err := s.scope(r)
	if err == nil && len(sc.matchers) == 0 {
		err = errors.New("no match[] parameter provided")
	}
	if err != nil {
		return nil, badData(err)
	}
	out := []labels.Labels{}
	seen := map[uint64]bool{}
	for _, m := range sc.matchers {
		set := sc.querier.Select(r.Context(), true, &storage.SelectHints{Start: sc.start.UnixMilli(), End: sc.end.UnixMilli(), Func: series.LabelsOnly}, m...)
		for set.Next() {
			if l := set.At().Labels(); !seen[l.Hash()] && (sc.hints.Limit == 0 || len(out) < sc.hints.Limit) {
				seen[l.Hash()] = true
				out = append(out, l)
			}
		}
		if set.Err() != nil {
			return nil, execError(set.Err())
		}
	}
	return out, nil
}

// exemplars answers with traces that can still be opened, so a click on a
// latency bucket never leads nowhere.
func (s *Server) exemplars(r *http.Request) (any, *apiError) {
	sc, err := s.scope(r)
	if err != nil {
		return nil, badData(err)
	}
	text, err := expression(r.FormValue("query"))
	if err != nil {
		return nil, badData(err)
	}
	expr, err := s.parser.ParseExpr(text)
	if err != nil {
		return nil, badData(err)
	}
	return s.series.Exemplars(sc.start.UnixMilli(), sc.end.UnixMilli(), s.traces.Has, parser.ExtractSelectors(expr)...), nil
}

func (s *Server) metadata(r *http.Request) (any, *apiError) {
	out := map[string]any{}
	for name, m := range s.writer.Metadata() {
		if want := r.FormValue("metric"); want == "" || want == name {
			out[name] = []any{m}
		}
	}
	return out, nil
}

func (s *Server) alerts(*http.Request) (any, *apiError) {
	return map[string]any{"alerts": s.rules.Alerts()}, nil
}

func (s *Server) ruleGroups(*http.Request) (any, *apiError) {
	return map[string]any{"groups": s.rules.Status()}, nil
}
