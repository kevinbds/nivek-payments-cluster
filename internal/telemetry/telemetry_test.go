package telemetry

import (
	"bufio"
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/model"
	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/traces"
	"github.com/prometheus/prometheus/promql/parser"
	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	collectorlogs "go.opentelemetry.io/proto/slim/otlp/collector/logs/v1"
	collectormetrics "go.opentelemetry.io/proto/slim/otlp/collector/metrics/v1"
	collectortrace "go.opentelemetry.io/proto/slim/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/slim/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/slim/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/slim/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/slim/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/slim/otlp/trace/v1"
	"google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// lab runs the service behind two real HTTP servers.
type lab struct {
	t         testing.TB
	s         *Server
	otlp, api string
}

func newLab(t testing.TB, cfg Config) *lab {
	t.Helper()
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	otlp, api := httptest.NewServer(s.Receiver()), httptest.NewServer(s.API())
	t.Cleanup(otlp.Close)
	t.Cleanup(api.Close)
	return &lab{t: t, s: s, otlp: otlp.URL, api: api.URL}
}

// get reads a JSON answer into out and returns the status.
func (l *lab) get(path string, out any) int {
	l.t.Helper()
	res, err := http.Get(l.api + path)
	if err != nil {
		l.t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	if err := json.NewDecoder(res.Body).Decode(out); err != nil {
		l.t.Fatalf("%s: %v", path, err)
	}
	return res.StatusCode
}

type promAnswer struct {
	Status, ErrorType, Error string
	Data                     struct {
		ResultType string
		Result     []struct {
			Metric map[string]string
			Value  [2]any
			Values [][2]any
		}
	}
}

// value runs an instant query with exactly one result.
func (l *lab) value(expr string) (v string, metric map[string]string) {
	l.t.Helper()
	var a promAnswer
	if code := l.get("/api/v1/query?query="+url.QueryEscape(expr), &a); code != 200 || len(a.Data.Result) != 1 {
		l.t.Fatalf("%s: status %d, %+v", expr, code, a)
	}
	v, _ = a.Data.Result[0].Value[1].(string)
	return v, a.Data.Result[0].Metric
}

func (l *lab) post(path, contentType, encoding string, body []byte) (*http.Response, []byte) {
	l.t.Helper()
	req, err := http.NewRequest(http.MethodPost, l.otlp+path, bytes.NewReader(body))
	if err != nil {
		l.t.Fatal(err)
	}
	req.Header.Set("Content-Type", contentType)
	if encoding != "" {
		req.Header.Set("Content-Encoding", encoding)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		l.t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	answer, err := io.ReadAll(res.Body)
	if err != nil {
		l.t.Fatal(err)
	}
	return res, answer
}

func zip(t testing.TB, data []byte) []byte {
	var b bytes.Buffer
	z := gzip.NewWriter(&b)
	if _, err := z.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

// sdk is one service instrumented with the real OpenTelemetry SDK and its
// official exporters.
type sdk struct {
	t       testing.TB
	traces  *sdktrace.TracerProvider
	metrics *sdkmetric.MeterProvider
	logs    *sdklog.LoggerProvider
}

func (l *lab) sdk(service string) *sdk {
	ctx, t := l.t.Context(), l.t
	res := resource.NewSchemaless(attribute.String("service.name", service), attribute.String("service.instance.id", service+"-0"), attribute.String("service.version", "1.0"))
	te, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(l.otlp+"/v1/traces"), otlptracehttp.WithCompression(otlptracehttp.GzipCompression))
	if err != nil {
		t.Fatal(err)
	}
	me, err := otlpmetrichttp.New(ctx, otlpmetrichttp.WithEndpointURL(l.otlp+"/v1/metrics"))
	if err != nil {
		t.Fatal(err)
	}
	le, err := otlploghttp.New(ctx, otlploghttp.WithEndpointURL(l.otlp+"/v1/logs"), otlploghttp.WithCompression(otlploghttp.GzipCompression))
	if err != nil {
		t.Fatal(err)
	}
	s := &sdk{t: t,
		traces:  sdktrace.NewTracerProvider(sdktrace.WithResource(res), sdktrace.WithBatcher(te)),
		metrics: sdkmetric.NewMeterProvider(sdkmetric.WithResource(res), sdkmetric.WithReader(sdkmetric.NewPeriodicReader(me, sdkmetric.WithInterval(time.Hour)))),
		logs:    sdklog.NewLoggerProvider(sdklog.WithResource(res), sdklog.WithProcessor(sdklog.NewBatchProcessor(le)))}
	t.Cleanup(func() {
		_ = s.traces.Shutdown(context.Background())
		_ = s.metrics.Shutdown(context.Background())
		_ = s.logs.Shutdown(context.Background())
	})
	return s
}

func (s *sdk) flush() {
	s.t.Helper()
	for _, f := range []func(context.Context) error{s.traces.ForceFlush, s.metrics.ForceFlush, s.logs.ForceFlush} {
		if err := f(s.t.Context()); err != nil {
			s.t.Fatal(err)
		}
	}
}

func TestSDKThroughEveryQuery(t *testing.T) {
	l := newLab(t, Config{})
	api, worker := l.sdk("payments-api"), l.sdk("antifraud")
	bounds := metric.WithExplicitBucketBoundaries(0.1, 0.5, 1)
	seconds, err := api.metrics.Meter("test").Float64Histogram("http.server.request.duration", metric.WithUnit("s"), bounds)
	if err != nil {
		t.Fatal(err)
	}
	route := metric.WithAttributes(attribute.String("http.route", "/v1/payments"))

	ctx, server := api.traces.Tracer("http").Start(t.Context(), "POST /v1/payments", trace.WithSpanKind(trace.SpanKindServer))
	id := server.SpanContext().TraceID()
	seconds.Record(ctx, 0.7, route)
	seconds.Record(ctx, 0.05, route)
	slog.New(otelslog.NewHandler("api", otelslog.WithLoggerProvider(api.logs))).ErrorContext(ctx, "card refused", "payment_id", "p1")
	subject := attribute.String("messaging.destination.name", "payments.requested")
	pub, producer := api.traces.Tracer("queue").Start(ctx, "publish", trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(subject))
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(pub, carrier)
	producer.End()
	server.End()
	_, consumer := worker.traces.Tracer("queue").Start(propagation.TraceContext{}.Extract(t.Context(), carrier), "process",
		trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(subject, attribute.Int("attempt", 1)))
	consumer.RecordError(io.ErrUnexpectedEOF)
	consumer.SetStatus(codes.Error, "model not loaded")
	consumer.End()
	worker.flush() // the end of the trace arrives before its start
	api.flush()
	l.s.collect(time.Now())

	var got struct {
		TraceID string `json:"trace_id"`
		Name    string
		State   string
		Partial bool
		Spans   []struct {
			Name, Kind, Service string
			Error               bool
			Status              string `json:"status_message"`
			Attributes          map[string]any
			Events              []struct{ Name string }
		}
	}
	if code := l.get("/api/traces/"+id.String(), &got); code != 200 || got.TraceID != id.String() || got.Name != "POST /v1/payments" || got.Partial || len(got.Spans) != 3 {
		t.Fatalf("%d %+v", code, got)
	}
	last := got.Spans[2]
	if last.Service != "antifraud" || last.Kind != "consumer" || !last.Error || last.Status != "model not loaded" || last.Attributes["attempt"] != 1.0 || last.Events[0].Name != "exception" {
		t.Errorf("%+v", last)
	}

	var list struct {
		Traces []struct{ Services []traces.ServiceCount }
	}
	for path, want := range map[string]int{"service=antifraud": 1, "error=true": 1, "error=false": 0, "min_duration_ms=60000": 0, "service=ledger": 0} {
		if l.get("/api/traces?"+path, &list); len(list.Traces) != want {
			t.Errorf("%s: %d traces", path, len(list.Traces))
		}
	}

	var logs struct {
		Logs []struct {
			Severity, Body, Service string
			TraceID                 string `json:"trace_id"`
			Attributes              map[string]any
		}
	}
	l.get("/api/logs?severity=error&trace_id="+id.String(), &logs)
	if len(logs.Logs) != 1 || logs.Logs[0].Body != "card refused" || logs.Logs[0].Severity != "ERROR" || logs.Logs[0].Attributes["payment_id"] != "p1" {
		t.Errorf("%+v", logs)
	}

	if v, _ := l.value(`sum by (job) (http_server_request_duration_seconds_bucket{le="0.5"})`); v != "1" {
		t.Errorf("bucket = %s", v)
	}
	if v, m := l.value(`http_server_request_duration_seconds_sum`); v != "0.75" || m["job"] != "payments-api" || m["instance"] != "payments-api-0" || m["http_route"] != "/v1/payments" || m["otel_scope_name"] != "test" {
		t.Errorf("sum = %s %v", v, m)
	}
	if v, _ := l.value(`http_server_request_duration_seconds_count * on (job, instance) group_left (service_version) target_info{service_version="1.0"}`); v != "2" {
		t.Errorf("join with target_info = %s", v)
	}

	// From the bucket of slow requests to one of them.
	var ex struct {
		Data []struct {
			SeriesLabels map[string]string
			Exemplars    []struct{ Labels map[string]string }
		}
	}
	l.get("/api/v1/query_exemplars?query="+url.QueryEscape(`histogram_quantile(0.99, rate(http_server_request_duration_seconds_bucket{le="1"}[5m]))`), &ex)
	if len(ex.Data) != 1 || ex.Data[0].SeriesLabels["le"] != "1" || ex.Data[0].Exemplars[0].Labels["trace_id"] != id.String() {
		t.Errorf("%+v", ex)
	}

	var graph struct {
		Nodes []Node
		Edges []Edge
	}
	l.get("/api/graph?window=1m", &graph)
	if len(graph.Edges) != 1 || graph.Edges[0].Caller != "payments-api" || graph.Edges[0].Callee != "antifraud" || graph.Edges[0].Type != "queue" ||
		graph.Edges[0].Destination != "payments.requested" || graph.Edges[0].Rate <= 0 || graph.Edges[0].ErrorRatio != 1 || graph.Edges[0].P95 == nil || graph.Edges[0].WaitP95 == nil {
		t.Errorf("%+v", graph)
	}
}

func TestPrometheusAPI(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	l := newLab(t, Config{Now: func() time.Time { return now }})
	for i := range 4 {
		l.metrics(counter("requests", float64(i*10), now.Add(time.Duration(i)*10*time.Second), "code", "200"), gauge("temperature", math.NaN(), now.Add(time.Duration(i)*10*time.Second)))
	}
	now = now.Add(30 * time.Second)

	var a promAnswer
	end := now.Unix()
	code := l.get(fmt.Sprintf("/api/v1/query_range?query=requests_total&start=%d&end=%d&step=10s", end-30, end), &a)
	if code != 200 || a.Data.ResultType != "matrix" || len(a.Data.Result) != 1 || len(a.Data.Result[0].Values) != 4 {
		t.Fatalf("%d %+v", code, a)
	}
	for i, p := range a.Data.Result[0].Values {
		if p[0] != float64(end-30+int64(i)*10) || p[1] != fmt.Sprint(i*10) {
			t.Errorf("point %d: %v", i, p)
		}
	}
	if v, _ := l.value(`temperature`); v != "NaN" {
		t.Errorf("NaN became %s", v)
	}

	// Grafana sends queries as a form.
	res, err := http.PostForm(l.api+"/api/v1/query", url.Values{"query": {`sum(rate(requests_total[30s]))`}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	if err := json.NewDecoder(res.Body).Decode(&a); err != nil || a.Data.Result[0].Value[1] != "1" {
		t.Errorf("%v %+v", err, a)
	}

	var names struct{ Data []string }
	l.get("/api/v1/labels?match[]=requests_total", &names)
	if !slices.Equal(names.Data, []string{"__name__", "code", "job"}) {
		t.Errorf("%v", names)
	}
	l.get("/api/v1/label/__name__/values", &names)
	if !slices.Equal(names.Data, []string{"requests_total", "temperature"}) {
		t.Errorf("%v", names)
	}
	l.get("/api/v1/label/__name__/values?end=1000", &names)
	if len(names.Data) != 0 {
		t.Errorf("the time range is ignored: %v", names)
	}
	var sets struct{ Data []map[string]string }
	l.get("/api/v1/series?match[]="+url.QueryEscape(`{code=~"2.."}`), &sets)
	if len(sets.Data) != 1 || sets.Data[0]["__name__"] != "requests_total" {
		t.Errorf("%v", sets)
	}

	for path, want := range map[string]string{
		"/api/v1/query?query=sum(":                              "bad_data",
		"/api/v1/query?query=1&time=yesterday":                  "bad_data",
		"/api/v1/query_range?query=1&start=0&end=100000&step=1": "bad_data",
		"/api/v1/query_range?query=1&start=0&end=1&step=0":      "bad_data",
		"/api/v1/query_range?query=1&start=0&end=1&step=0.0005": "bad_data",
		"/api/v1/series": "bad_data",
		"/api/v1/query?query=" + strings.Repeat("-", maxExpression) + "1":                               "bad_data",
		"/api/v1/query_range?start=0&end=1&step=1&query=" + strings.Repeat("(", maxExpression+1):        "bad_data",
		"/api/v1/query_exemplars?query=" + strings.Repeat("a", maxExpression+1):                         "bad_data",
		"/api/v1/labels?match[]=" + strings.Repeat("a", maxExpression+1):                                "bad_data",
		"/api/v1/query?query=" + url.QueryEscape(`requests_total + on() group_left() {__name__=~".+"}`): "execution",
	} {
		a = promAnswer{}
		if code := l.get(path, &a); code < 400 || a.Status != "error" || a.ErrorType != want {
			t.Errorf("%s: %d %+v", path, code, a)
		}
	}
}

// A large answer leaves in pieces. Together they are what the generic encoder
// writes at once.
func TestAnswerInPieces(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	l := newLab(t, Config{Now: func() time.Time { return now }})
	for i := range 50 {
		now = now.Add(time.Second)
		l.metrics(gauge("temperature", float64(i)/3, now, "room", fmt.Sprintf(`<%d> "é"`, i)))
	}
	type data struct {
		Type   parser.ValueType `json:"resultType"`
		Result parser.Value     `json:"result"`
	}
	for _, expr := range []string{`temperature`, `rate(temperature[10s])`, `nothing`} { // the second one has a note about the name
		q, err := l.s.engine.NewRangeQuery(t.Context(), l.s.series, nil, expr, now.Add(-40*time.Second), now, 100*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		defer q.Close()
		res := q.Exec(t.Context())
		if res.Err != nil {
			t.Fatal(res.Err)
		}
		warnings, infos := res.Warnings.AsStrings(expr, 10, 10)
		want, err := json.Marshal(struct {
			Status   string   `json:"status"`
			Data     data     `json:"data"`
			Warnings []string `json:"warnings,omitempty"`
			Infos    []string `json:"infos,omitempty"`
		}{"success", data{res.Value.Type(), res.Value}, warnings, infos})
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		l.s.API().ServeHTTP(w, httptest.NewRequest(http.MethodGet,
			fmt.Sprintf("/api/v1/query_range?query=%s&start=%d&end=%d&step=0.1", url.QueryEscape(expr), now.Unix()-40, now.Unix()), nil))
		if !bytes.Equal(w.Body.Bytes(), want) || expr == "temperature" && len(want) < 3*answerPiece {
			t.Errorf("%s: %d and %d bytes\n got %.300s\nwant %.300s", expr, w.Body.Len(), len(want), w.Body, want)
		}
	}
}

// Every endpoint that reads series waits for its turn, no longer than a query
// may take, and stops when its time is over.
func TestReadersOfSeriesTakeTurns(t *testing.T) {
	l := newLab(t, Config{})
	api := l.s.API()
	ask := func(ctx context.Context, path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		api.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil).WithContext(ctx))
		return w
	}
	paths := []string{"/api/v1/query?query=up", "/api/v1/query_range?query=up&start=0&end=1&step=1", "/api/v1/query_exemplars?query=up",
		"/api/v1/series?match[]=up", "/api/v1/labels", "/api/v1/label/job/values", "/api/graph"}
	over, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	for _, path := range paths[3:] {
		for range 20 { // a slot is free, so whether one is taken is a matter of luck
			if w := ask(over, path); w.Code != http.StatusServiceUnavailable {
				t.Fatalf("%s when the time is over: %d %s", path, w.Code, w.Body)
			}
		}
	}
	for range parallelQueries {
		l.s.querying <- struct{}{}
	}
	for _, path := range paths {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		w := ask(ctx, path)
		cancel()
		if w.Code != http.StatusServiceUnavailable || path != "/api/graph" && !strings.Contains(w.Body.String(), `"errorType":"timeout"`) {
			t.Errorf("%s: %d %s", path, w.Code, w.Body)
		}
	}
	for _, path := range []string{"/api/v1/alerts", "/api/v1/rules", "/api/v1/metadata", "/api/logs"} {
		if w := ask(t.Context(), path); w.Code != http.StatusOK {
			t.Errorf("%s does not need a slot: %d %s", path, w.Code, w.Body)
		}
	}
}

// metrics sends points through the protobuf endpoint and returns the answer.
func (l *lab) metrics(ms ...*metricspb.Metric) *collectormetrics.ExportMetricsPartialSuccess {
	l.t.Helper()
	body, err := proto.Marshal(&collectormetrics.ExportMetricsServiceRequest{ResourceMetrics: []*metricspb.ResourceMetrics{{
		Resource:     &resourcepb.Resource{Attributes: attrs("service.name", "test")},
		ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: ms}}}}})
	if err != nil {
		l.t.Fatal(err)
	}
	res, answer := l.post("/v1/metrics", typeProtobuf, "", body)
	var out collectormetrics.ExportMetricsServiceResponse
	if err := proto.Unmarshal(answer, &out); err != nil || res.StatusCode != 200 {
		l.t.Fatalf("%s %v", res.Status, err)
	}
	return out.PartialSuccess
}

func attrs(kv ...string) (out []*commonpb.KeyValue) {
	for i := 0; i < len(kv); i += 2 {
		out = append(out, &commonpb.KeyValue{Key: kv[i], Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: kv[i+1]}}})
	}
	return out
}

func points(v float64, at time.Time, kv []string) []*metricspb.NumberDataPoint {
	return []*metricspb.NumberDataPoint{{Attributes: attrs(kv...), TimeUnixNano: uint64(at.UnixNano()), Value: &metricspb.NumberDataPoint_AsDouble{AsDouble: v}}}
}

func gauge(name string, v float64, at time.Time, kv ...string) *metricspb.Metric {
	return &metricspb.Metric{Name: name, Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: points(v, at, kv)}}}
}

func counter(name string, v float64, at time.Time, kv ...string) *metricspb.Metric {
	return &metricspb.Metric{Name: name, Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{IsMonotonic: true,
		AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE, DataPoints: points(v, at, kv)}}}
}

func TestJSONRequest(t *testing.T) {
	l := newLab(t, Config{})
	now := time.Now().UnixNano()
	// Lower case names, identifiers in hexadecimal, 64-bit numbers as text and
	// a field from the future: what the specification asks a receiver to read.
	body := fmt.Appendf(nil, `{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"page"}}]},
		"scopeSpans":[{"scope":{"name":"js"},"spans":[
		{"traceId":"5B8EFFF798038103D269B633813FC60C","spanId":"EEE19B7EC3C1B174","parentSpanId":"","name":"click","kind":3,"fromTheFuture":true,
		 "startTimeUnixNano":"%d","endTimeUnixNano":"%d","attributes":[{"key":"n","value":{"intValue":"42"}},{"key":"list","value":{"arrayValue":{"values":[{"boolValue":true}]}}}],"status":{"code":2,"message":"no"}},
		{"traceId":"5B8EFFF7","spanId":"EEE19B7EC3C1B174","name":"short identifier"}]}]}]}`, now, now+2_500_000)
	res, answer := l.post("/v1/traces", typeJSON+"; charset=utf-8", "gzip", zip(t, body))
	if res.StatusCode != 200 || res.Header.Get("Content-Type") != typeJSON || !strings.Contains(strings.ReplaceAll(string(answer), " ", ""), `"rejectedSpans":"1"`) {
		t.Errorf("%s %s", res.Status, answer)
	}
	var got struct {
		Spans []struct {
			SpanID     string  `json:"span_id"`
			Duration   float64 `json:"duration_ms"`
			Kind       string
			Error      bool
			Attributes map[string]any
		}
	}
	if code := l.get("/api/traces/5b8efff798038103d269b633813fc60c", &got); code != 200 || got.Spans[0].SpanID != "eee19b7ec3c1b174" || got.Spans[0].Duration != 2.5 ||
		got.Spans[0].Kind != "client" || !got.Spans[0].Error || fmt.Sprint(got.Spans[0].Attributes) != "map[list:[true] n:42]" {
		t.Errorf("%d %+v", code, got)
	}

	logs := fmt.Appendf(nil, `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"timeUnixNano":"%d","severityNumber":13,"body":{"stringValue":"hello"},"traceId":"5B8EFFF798038103D269B633813FC60C"}]}]}]}`, now)
	if res, answer := l.post("/v1/logs", typeJSON, "", logs); res.StatusCode != 200 || string(answer) != "{}" {
		t.Errorf("%s %s", res.Status, answer)
	}
	var found struct {
		Logs []struct{ Severity, Service string }
	}
	if l.get("/api/logs?trace_id=5b8efff798038103d269b633813fc60c", &found); len(found.Logs) != 1 || found.Logs[0].Severity != "WARN" || found.Logs[0].Service != "unknown_service" {
		t.Errorf("%+v", found)
	}
}

func TestBadRequests(t *testing.T) {
	l := newLab(t, Config{})
	bomb := zip(t, make([]byte, maxBody+1))
	if len(bomb) > maxCompressed {
		t.Fatal("the bomb is caught by the wrong limit")
	}
	for _, tc := range []struct {
		name, contentType, encoding string
		body                        []byte
		want                        int
	}{
		{"empty is valid", typeProtobuf, "", nil, 200},
		{"not protobuf", typeProtobuf, "", []byte("hello"), 400},
		{"not JSON", typeJSON, "", []byte("{"), 400},
		{"not gzip", typeProtobuf, "gzip", []byte("hello"), 400},
		{"cut gzip", typeProtobuf, "gzip", bomb[:len(bomb)/2], 400},
		{"other type", "text/plain", "", nil, 415},
		{"other compression", typeProtobuf, "br", nil, 415},
		{"too large", typeProtobuf, "", make([]byte, maxCompressed+1), 413},
		{"too large inside", typeProtobuf, "gzip", bomb, 413},
	} {
		for _, path := range []string{"/v1/traces", "/v1/metrics", "/v1/logs"} {
			res, answer := l.post(path, tc.contentType, tc.encoding, tc.body)
			if res.StatusCode != tc.want {
				t.Errorf("%s %s: %s", tc.name, path, res.Status)
			}
			if tc.want == 200 || tc.contentType == typeJSON {
				continue
			}
			var st status.Status // the specification asks for this message
			if err := proto.Unmarshal(answer, &st); err != nil || st.Message == "" {
				t.Errorf("%s: %v %q", tc.name, err, answer)
			}
		}
	}
	if res, err := http.Get(l.otlp + "/v1/traces"); err != nil || res.StatusCode != 405 {
		t.Errorf("%v %v", res, err)
	}
}

// A few kilobytes can unpack to gigabytes. The receiver must stop at its limit,
// not notice the size afterwards.
func TestBombIsNotUnpacked(t *testing.T) {
	l := newLab(t, Config{})
	bomb := zip(t, make([]byte, 16*maxBody))
	if len(bomb) > maxCompressed {
		t.Fatal("the bomb is caught by the wrong limit")
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if res, _ := l.post("/v1/traces", typeProtobuf, "gzip", bomb); res.StatusCode != 413 {
		t.Error(res.Status)
	}
	runtime.ReadMemStats(&after)
	if used := after.TotalAlloc - before.TotalAlloc; used > 8*maxBody {
		t.Errorf("%d MiB allocated for a request that was refused", used>>20)
	}
}

// Two bytes can become a message of more than a hundred, so a limit on the size
// alone still lets one request fill the pod.
func TestEmptyMessagesAreCounted(t *testing.T) {
	l := newLab(t, Config{})
	field := func(num protowire.Number, v []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(nil, num, protowire.BytesType), v)
	}
	attributes := bytes.Repeat(field(9, nil), maxBody/2-100)
	list := strings.TrimSuffix(strings.Repeat("{},", maxBody/3-100), ",")
	// A list of small numbers takes eight times its size: ExponentialHistogram,
	// data_points, positive, bucket_counts.
	numbers := field(10, field(1, field(8, field(2, make([]byte, maxBody-100)))))
	for _, tc := range []struct {
		name, path, contentType string
		body                    []byte
	}{
		{"protobuf", "/v1/traces", typeProtobuf, field(1, field(2, field(2, attributes)))},
		{"numbers", "/v1/metrics", typeProtobuf, field(1, field(2, field(2, numbers)))},
		{"JSON", "/v1/traces", typeJSON, []byte(`{"resourceSpans":[{"scopeSpans":[{"spans":[{"attributes":[` + list + `]}]}]}]}`)},
	} {
		body := zip(t, tc.body)
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		if res, answer := l.post(tc.path, tc.contentType, "gzip", body); res.StatusCode != 413 {
			t.Errorf("%s: %s %.200s", tc.name, res.Status, answer)
		}
		runtime.ReadMemStats(&after)
		if used := after.TotalAlloc - before.TotalAlloc; used > 12*maxBody {
			t.Errorf("%s: %d MiB allocated for a request that was refused", tc.name, used>>20)
		}
	}
	// Counting must not be an attack itself: every level takes some stack.
	nested := []byte{}
	for range 50 { // AnyValue.array_value, ArrayValue.values
		nested = field(5, field(1, nested))
	}
	if left := room(nested, (&commonpb.AnyValue{}).ProtoReflect().Descriptor(), maxDecoded, 10); left < maxDecoded*9/10 {
		t.Errorf("went to the bottom: %d", maxDecoded-left)
	}

	spans := span(1, "api")
	batch := spans.ResourceSpans[0].ScopeSpans[0]
	for range 8_192 { // what an OpenTelemetry Collector sends by default
		batch.Spans = append(batch.Spans, &tracepb.Span{TraceId: append(make([]byte, 15), 2), SpanId: append(make([]byte, 7), 2), Name: "work",
			Attributes: attrs("http.request.method", "POST", "http.route", "/v1/payments", "db.system.name", "postgresql", "db.query.text", strings.Repeat("select ", 20),
				"payment.id", "1", "url.scheme", "http", "server.address", "api", "server.port", "8080", "code.file.path", "server.go")})
	}
	body, err := proto.Marshal(spans)
	if err != nil {
		t.Fatal(err)
	}
	if res, _ := l.post("/v1/traces", typeProtobuf, "", body); res.StatusCode != 200 {
		t.Errorf("a large batch of ordinary spans: %s", res.Status)
	}
}

// In one piece it would keep the only thread of the browser, and the garbage of
// all of it.
func TestLargeRequestIsStoredInParts(t *testing.T) {
	var looks atomic.Int64 // the store asks for the time once for each part
	l := newLab(t, Config{Now: func() time.Time { looks.Add(1); return time.Now() }})
	in := span(1, "api")
	batch := in.ResourceSpans[0].ScopeSpans[0]
	for i := range 9_999 {
		batch.Spans = append(batch.Spans, &tracepb.Span{TraceId: binary.BigEndian.AppendUint64(make([]byte, 8), uint64(i+2)), SpanId: []byte("12345678")})
	}
	body, err := proto.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	looks.Store(0)
	if res, _ := l.post("/v1/traces", typeProtobuf, "", body); res.StatusCode != 200 || l.s.traces.Stats().Spans != 10_000 {
		t.Fatalf("%s, %+v", res.Status, l.s.traces.Stats())
	}
	if n := looks.Load(); n < 10 {
		t.Errorf("stored in %d parts", n)
	}
}

// Senders repeat a request after 503 and drop its data after 400.
func TestSlowUploadMayComeAgain(t *testing.T) {
	l := newLab(t, Config{})
	srv := httptest.NewUnstartedServer(nil)
	srv.Config = newHTTPServer(t.Context(), l.s.Receiver())
	srv.Config.ReadTimeout = 50 * time.Millisecond
	srv.Start()
	defer srv.Close()
	for _, encoding := range []string{"identity", "gzip"} {
		conn, err := net.Dial("tcp", srv.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		if _, err := fmt.Fprintf(conn, "POST /v1/traces HTTP/1.1\r\nHost: x\r\nContent-Type: %s\r\nContent-Encoding: %s\r\nContent-Length: 100\r\n\r\n\x1f\x8b", typeProtobuf, encoding); err != nil {
			t.Fatal(err)
		}
		res, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatal(err)
		}
		_ = res.Body.Close()
		if res.StatusCode != 503 || res.Header.Get("Retry-After") == "" {
			t.Errorf("%s: %s %v", encoding, res.Status, res.Header)
		}
	}
}

func TestLogTooLargeIsReported(t *testing.T) {
	l := newLab(t, Config{MemoryBytes: 4 << 20})
	at := uint64(time.Now().UnixNano())
	large := &logspb.LogRecord{TimeUnixNano: at}
	for range 10 {
		large.Attributes = append(large.Attributes, attrs("payload", strings.Repeat("x", 10_000))...)
	}
	body, err := proto.Marshal(&collectorlogs.ExportLogsServiceRequest{ResourceLogs: []*logspb.ResourceLogs{{ScopeLogs: []*logspb.ScopeLogs{{
		LogRecords: []*logspb.LogRecord{{TimeUnixNano: at}, large, {TimeUnixNano: at}}}}}}})
	if err != nil {
		t.Fatal(err)
	}
	res, answer := l.post("/v1/logs", typeProtobuf, "", body)
	var out collectorlogs.ExportLogsServiceResponse
	if err := proto.Unmarshal(answer, &out); err != nil || res.StatusCode != 200 || out.PartialSuccess.GetRejectedLogRecords() != 1 || l.s.logs.Stats().Records != 2 {
		t.Errorf("%v %s %v", err, res.Status, out.PartialSuccess)
	}
}

func TestBusyReceiverAsksToComeBack(t *testing.T) {
	l := newLab(t, Config{})
	for range parallelReceives {
		l.s.receiving <- struct{}{}
	}
	if res, _ := l.post("/v1/traces", typeProtobuf, "", nil); res.StatusCode != 503 || res.Header.Get("Retry-After") == "" {
		t.Errorf("%s %v", res.Status, res.Header)
	}
}

func TestExplosionIsReportedAndVisible(t *testing.T) {
	now := time.Now()
	l := newLab(t, Config{MaxSeries: 100, Now: func() time.Time { return now }})
	var ms []*metricspb.Metric
	for i := range 1_000 {
		ms = append(ms, gauge("cart.size", 1, now, "user", fmt.Sprint(i)))
	}
	ps := l.metrics(ms...)
	if ps.GetRejectedDataPoints() != 900 || !strings.Contains(ps.GetErrorMessage(), "series_limit: 900") {
		t.Errorf("%+v", ps)
	}
	l.s.collect(now)
	if v, _ := l.value(`telemetry_series_refused{metric="cart_size"}`); v != "900" {
		t.Errorf("refused = %s", v)
	}
	if v, _ := l.value(`telemetry_samples_rejected_total{reason="series_limit"}`); v != "900" {
		t.Errorf("rejected = %s", v)
	}
}

// exploding is a gauge with the same n values of one label every time.
func exploding(name string, n int, at time.Time) *metricspb.Metric {
	m := gauge(name, 1, at, "user", "0")
	for i := range n - 1 {
		m.GetGauge().DataPoints = append(m.GetGauge().DataPoints, points(1, at, []string{"user", fmt.Sprint(i + 1)})...)
	}
	return m
}

func TestConfigFromEnv(t *testing.T) {
	if c, err := ConfigFromEnv(); err != nil || c.MemoryBytes != 48<<20 || c.Retention != time.Hour || c.MaxSeries != 10_000 || c.TracesPerSecond != 5 {
		t.Errorf("%+v %v", c, err)
	}
	for name, values := range map[string][]string{
		"TELEMETRY_MEMORY_MIB":        {"3", "x"},
		"TELEMETRY_RETENTION":         {"0", "-1h", "59s", "1"},
		"TELEMETRY_MAX_SERIES":        {"0", "-1", "1.5"},
		"TELEMETRY_TRACES_PER_SECOND": {"0", "-1", "NaN", "many"},
	} {
		for _, v := range values {
			t.Run(name+"="+v, func(t *testing.T) {
				t.Setenv(name, v)
				if _, err := ConfigFromEnv(); err == nil || !strings.HasPrefix(err.Error(), name+": want ") || !strings.HasSuffix(err.Error(), strconv.Quote(v)) {
					t.Errorf("error %v", err)
				}
			})
		}
	}
}

func TestOwnVersion(t *testing.T) {
	now := time.Now()
	l := newLab(t, Config{Now: func() time.Time { return now }})
	for _, set := range []string{"1.0", ""} {
		t.Setenv("SERVICE_VERSION", set)
		now = now.Add(10 * time.Second)
		l.s.collect(now)
		want := cmp.Or(set, platform.Version())
		if v, _ := l.value(`target_info{job="telemetry", service_version="` + want + `"}`); v != "1" {
			t.Errorf("SERVICE_VERSION=%q: %q", set, v)
		}
	}
}

// The usual explosion is the same series refused again and again, until somebody
// repairs the metric. The alert goes on as long and names the right one.
func TestRefusingSeriesAlert(t *testing.T) {
	now := time.Now().Add(-time.Hour)
	l := newLab(t, Config{MaxSeries: 100, Now: func() time.Time { return now }})
	run := func(name string) (firing []string) {
		for range 8 * 6 {
			now = now.Add(10 * time.Second)
			if name != "" {
				l.metrics(exploding(name, 200, now))
			}
			l.s.collect(now)
			l.s.series.Maintain()
			l.s.rules.Tick(t.Context(), now)
		}
		for _, a := range l.s.rules.Alerts() {
			firing = append(firing, a.Labels.Get("alertname")+" "+a.Labels.Get("metric")+" "+string(a.State))
		}
		return firing
	}
	for _, step := range []struct{ metric, want string }{
		{"cart.size", "TelemetryRefusingSeries cart_size firing"}, {"basket.size", "TelemetryRefusingSeries basket_size firing"}, {"", ""},
	} {
		if got := strings.Join(run(step.metric), ", "); got != step.want {
			t.Errorf("refusing %q: %q, want %q", step.metric, got, step.want)
		}
	}
}

func span(id byte, service string) *collectortrace.ExportTraceServiceRequest {
	now := uint64(time.Now().UnixNano())
	return &collectortrace.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{Resource: &resourcepb.Resource{Attributes: attrs("service.name", service)},
		ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{{TraceId: append(make([]byte, 15), id), SpanId: append(make([]byte, 7), id), Name: "work", StartTimeUnixNano: now, EndTimeUnixNano: now + 1e6}}}}}}}
}

func (l *lab) span(id byte, service string) {
	l.t.Helper()
	body, err := proto.Marshal(span(id, service))
	if err != nil {
		l.t.Fatal(err)
	}
	if res, _ := l.post("/v1/traces", typeProtobuf, "", body); res.StatusCode != 200 {
		l.t.Fatal(res.Status)
	}
}

func eventually(t testing.TB, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("timeout: " + what)
		}
	}
}

func (l *lab) readers() int { n, _ := l.s.hub.stats(); return n }

func TestStream(t *testing.T) {
	l := newLab(t, Config{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, l.api+"/api/stream?service=ledger", nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := http.DefaultClient.Do(req) // returns although nothing was sent yet
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	eventually(t, "reader joined", func() bool { return l.readers() == 1 })
	l.span(1, "payments-api")
	l.span(2, "ledger")
	line, err := bufio.NewReader(res.Body).ReadBytes('\n')
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Type string
		Span struct {
			Service string
			TraceID string `json:"trace_id"`
		}
	}
	if err := json.Unmarshal(line, &got); err != nil || got.Type != "span" || got.Span.Service != "ledger" || !strings.HasSuffix(got.Span.TraceID, "02") {
		t.Errorf("%v %s", err, line)
	}
	cancel()
	eventually(t, "reader left", func() bool { return l.readers() == 0 })
}

// ReadTimeout is for requests that arrive too slowly, not for answers without end.
func TestStreamOutlivesReadTimeout(t *testing.T) {
	l := newLab(t, Config{})
	srv := httptest.NewUnstartedServer(l.s.API())
	srv.Config.ReadTimeout = 50 * time.Millisecond
	srv.Start()
	defer srv.Close()
	res, err := http.Get(srv.URL + "/api/stream")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	time.Sleep(200 * time.Millisecond) // the timeout itself is under test
	l.span(1, "ledger")
	if line, err := bufio.NewReader(res.Body).ReadString('\n'); err != nil || !strings.Contains(line, "ledger") {
		t.Errorf("%v %q", err, line)
	}
}

// serve runs h with the deadlines of the service, shortened to one for writing.
func serve(t *testing.T, h http.Handler, writeTimeout time.Duration) string {
	t.Helper()
	srv := httptest.NewUnstartedServer(nil)
	srv.Config = newHTTPServer(t.Context(), h)
	if srv.Config.WriteTimeout <= 0 {
		t.Fatal("an answer may take forever")
	}
	srv.Config.WriteTimeout = writeTimeout
	srv.Start()
	t.Cleanup(srv.Close)
	return srv.URL
}

// Silence is normal, and the batch after it must arrive whole. It is larger than
// the buffers of net/http, which hide a connection that cannot write any more.
func TestStreamSurvivesSilence(t *testing.T) {
	const timeout = 300 * time.Millisecond
	l := newLab(t, Config{})
	l.s.hub.writeTimeout = timeout
	res, err := http.Get(serve(t, l.s.API(), timeout) + "/api/stream")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	batch := []*model.Log{}
	for range 100 {
		batch = append(batch, &model.Log{Service: "x", Body: strings.Repeat("x", 100)})
	}
	lines := bufio.NewScanner(res.Body)
	for round := range 2 {
		time.Sleep(timeout * 3 / 2) // the timeout itself is under test
		l.s.hub.logs(batch)
		for i := range batch {
			if !lines.Scan() {
				t.Fatalf("round %d ended after %d of %d lines: %v", round, i, len(batch), lines.Err())
			}
		}
	}
}

func TestStalledClientLetsGo(t *testing.T) {
	l := newLab(t, Config{MemoryBytes: 1 << 30})
	records := []*model.Log{}
	for range maxLimit {
		records = append(records, &model.Log{Service: "x", Body: strings.Repeat("x", 16<<10)})
	}
	l.s.logs.Add(records)
	api, returned := l.s.API(), make(chan struct{})
	addr := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(returned)
		api.ServeHTTP(w, r)
	}), 100*time.Millisecond)
	conn, err := net.Dial("tcp", strings.TrimPrefix(addr, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := io.WriteString(conn, "GET /api/logs?limit=1000 HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	select { // nobody reads from conn, and 16 MiB do not fit in the sockets
	case <-returned:
	case <-time.After(10 * time.Second):
		t.Error("the answer is still in memory")
	}
}

func TestSlowReaderIsDropped(t *testing.T) {
	l := newLab(t, Config{})
	conn, err := net.Dial("tcp", strings.TrimPrefix(l.api, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := io.WriteString(conn, "GET /api/stream HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "reader joined", func() bool { return l.readers() == 1 })
	// Nobody reads from conn. The sockets take some megabytes, then the backlog
	// fills up, and ingestion must not notice.
	list := []*model.Log{}
	for range 100 {
		list = append(list, &model.Log{Service: "x", Body: strings.Repeat("x", 10_000)})
	}
	start := time.Now()
	for range 200 {
		l.s.hub.logs(list)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("ingestion waited for the reader: %v", took)
	}
	if n, dropped := l.s.hub.stats(); n != 0 || dropped != 1 {
		t.Errorf("%d readers, %d dropped", n, dropped)
	}
}

// The rules shipped with the service, against the metrics the services send.
func TestDefaultAlerts(t *testing.T) {
	start := time.Now().Add(-30 * time.Minute).Truncate(time.Minute)
	now := start
	l := newLab(t, Config{Now: func() time.Time { return now }})
	settled := func(total, fast uint64) *metricspb.Metric {
		sum := float64(total)
		return &metricspb.Metric{Name: "payments.settlement.duration", Unit: "s", Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{
			AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
			DataPoints: []*metricspb.HistogramDataPoint{{StartTimeUnixNano: uint64(start.UnixNano()), TimeUnixNano: uint64(now.UnixNano()), Count: total, Sum: &sum,
				ExplicitBounds: []float64{1, 5, 30}, BucketCounts: []uint64{0, fast, total - fast, 0}}}}}}
	}
	firing := func() (out []string) {
		for _, a := range l.s.rules.Alerts() {
			if a.State == "firing" {
				out = append(out, a.Labels.Get("alertname"))
			}
		}
		slices.Sort(out)
		return slices.Compact(out)
	}
	var total, fast uint64
	uptime := 0.0
	// run sends a report every 2 seconds, with one payment each.
	run := func(d time.Duration, slow bool, more ...func() *metricspb.Metric) {
		for end := now.Add(d); now.Before(end); {
			now = now.Add(2 * time.Second)
			uptime += 2
			total++
			if !slow {
				fast++
			}
			ms := []*metricspb.Metric{settled(total, fast), gauge("process.uptime", uptime, now)}
			ms[1].Unit = "s"
			for _, m := range more {
				ms = append(ms, m())
			}
			l.metrics(ms...)
			l.s.collect(now)
			l.s.rules.Tick(t.Context(), now)
		}
	}
	healthy := func(d time.Duration) {
		t.Helper()
		run(d, false, func() *metricspb.Metric {
			return gauge("nats.consumer.pending", 3, now, "stream", "PAYMENTS", "consumer", "ledger")
		}, func() *metricspb.Metric { return gauge("invariants.violated", 0, now, "pod", "a") })
	}
	healthy(6 * time.Minute)
	if got := firing(); len(got) != 0 {
		t.Fatalf("healthy, but %v", got)
	}
	for _, g := range l.s.rules.Status() {
		for _, r := range g.Rules {
			if r.Health != "ok" {
				t.Errorf("%s: %s", r.Name, r.LastError)
			}
		}
	}

	run(2*time.Minute, true)
	if got := firing(); !slices.Contains(got, "PaymentLatencyBudgetBurningFast") {
		t.Errorf("slow payments: %v", got)
	}
	healthy(time.Minute) // the short window ends the page at once
	if got := firing(); slices.Contains(got, "PaymentLatencyBudgetBurningFast") {
		t.Errorf("recovered, but %v", got)
	}

	// The first dead letter ever: a counter that starts at 1. Somebody else's
	// metric is over its limit at that moment, which is no reason to miss it.
	run(12*time.Second, false, func() *metricspb.Metric { return exploding("cart.size", 2_050, now) }, func() *metricspb.Metric {
		m := counter("messaging.client.consumed.messages", 1, now, "outcome", "dead", "messaging.consumer.group.name", "ledger", "messaging.destination.name", "payments.approved")
		m.GetSum().DataPoints[0].StartTimeUnixNano = uint64(start.UnixNano())
		return m
	})
	if got := firing(); !slices.Contains(got, "DeadLetters") {
		t.Errorf("dead letter: %v", got)
	}
	run(time.Minute, false, func() *metricspb.Metric {
		return gauge("nats.consumer.pending", 5_000, now, "stream", "PAYMENTS", "consumer", "ledger")
	})
	if got := firing(); !slices.Contains(got, "ConsumerLagging") {
		t.Errorf("lag: %v", got)
	}
	run(time.Minute, false, func() *metricspb.Metric { return gauge("invariants.violated", 0, now, "pod", "a") },
		func() *metricspb.Metric { return gauge("invariants.violated", 2, now, "pod", "b") })
	if got := firing(); !slices.Contains(got, "MoneyDoesNotAddUp") {
		t.Errorf("lost money: %v", got)
	}
	for range 2 {
		uptime = 0
		healthy(12 * time.Second)
	}
	if got := firing(); !slices.Contains(got, "PodRestarting") {
		t.Errorf("restarts: %v", got)
	}
}

func BenchmarkReceiveTraces(b *testing.B) {
	l := newLab(b, Config{})
	const perRequest = 100
	req := span(1, "payments-api")
	proto0 := req.ResourceSpans[0].ScopeSpans[0].Spans[0]
	proto0.Attributes = attrs("http.request.method", "POST", "http.route", "/v1/payments", "code.function.name", "github.com/kevinbds/nivek-payments-cluster/internal/payments/api.(*server).createPayment",
		"code.file.path", "internal/payments/api/server.go", "db.query.text", strings.Repeat("select ", 20))
	var spans []*tracepb.Span
	for range perRequest {
		s, _ := proto.Clone(proto0).(*tracepb.Span)
		spans = append(spans, s)
	}
	req.ResourceSpans[0].ScopeSpans[0].Spans = spans
	h := l.s.Receiver()
	b.ReportAllocs()
	n := uint64(0)
	for b.Loop() {
		b.StopTimer()
		for i, s := range spans {
			n++
			if i%10 == 0 {
				s.TraceId = fmt.Appendf(nil, "%016x", n)
			} else {
				s.TraceId = spans[i-1].TraceId
			}
			s.SpanId = fmt.Appendf(nil, "%08x", n)
		}
		body, err := proto.Marshal(req)
		if err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		r := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(body))
		r.Header.Set("Content-Type", typeProtobuf)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 200 {
			b.Fatal(w.Body)
		}
	}
	b.ReportMetric(float64(n)/b.Elapsed().Seconds(), "spans/s")
}
