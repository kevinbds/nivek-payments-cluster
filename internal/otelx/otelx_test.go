package otelx

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	collectorlogs "go.opentelemetry.io/proto/slim/otlp/collector/logs/v1"
	collectormetrics "go.opentelemetry.io/proto/slim/otlp/collector/metrics/v1"
	collectortrace "go.opentelemetry.io/proto/slim/otlp/collector/trace/v1"
	metricspb "go.opentelemetry.io/proto/slim/otlp/metrics/v1"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
)

// capture is an OTLP receiver that keeps the bodies it got.
type capture struct {
	*httptest.Server
	mu     sync.Mutex
	bodies map[string][][]byte
	answer atomic.Pointer[http.HandlerFunc] // instead of 200
	calls  atomic.Int64
}

func newCapture(t *testing.T) *capture {
	c := &capture{bodies: map[string][][]byte{}}
	c.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.calls.Add(1)
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		if h := c.answer.Load(); h != nil {
			(*h)(w, r)
			return
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		c.bodies[r.URL.Path] = append(c.bodies[r.URL.Path], body)
	}))
	t.Cleanup(c.Close)
	return c
}

func (c *capture) all(path string) [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([][]byte(nil), c.bodies[path]...)
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(15 * time.Second); !ok(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("timeout: " + what)
		}
	}
}

// same decodes what both exporters sent, checks that ours has no field the
// schema does not know, and compares.
func same[M proto.Message](t *testing.T, c *capture, path string, empty func() M) {
	t.Helper()
	got := c.all(path)
	if len(got) != 2 {
		t.Fatalf("%s: %d requests", path, len(got))
	}
	official, ours := empty(), empty()
	if err := proto.Unmarshal(got[0], official); err != nil {
		t.Fatal(err)
	}
	if err := (proto.UnmarshalOptions{}).Unmarshal(got[1], ours); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(official, ours) {
		a, b := strings.Fields(prototext.Format(official)), strings.Fields(prototext.Format(ours))
		i := 0
		for i < min(len(a), len(b)) && a[i] == b[i] {
			i++
		}
		t.Errorf("%s: official\n%.300q\nours\n%.300q", path, a[max(0, i-6):], b[max(0, i-6):])
	}
	if len(got[0]) != len(got[1]) {
		t.Errorf("%s: %d bytes, official %d: something is repeated or unknown", path, len(got[1]), len(got[0]))
	}
}

var everyValue = []attribute.KeyValue{
	attribute.String("string", "text"), attribute.String("empty", ""), attribute.String("not utf8", "a\xffb"),
	attribute.Bool("true", true), attribute.Bool("false", false),
	attribute.Int64("negative", -7), attribute.Int64("zero", 0), attribute.Int64("max", math.MaxInt64),
	attribute.Float64("pi", 3.14), attribute.Float64("nothing", 0), attribute.Float64("inf", math.Inf(1)),
	attribute.StringSlice("strings", []string{"a", "", "c"}), attribute.Int64Slice("ints", []int64{1, 0, -1}),
	attribute.BoolSlice("bools", []bool{true, false}), attribute.Float64Slice("floats", []float64{0, 1.5}), attribute.StringSlice("none", nil),
	attribute.String("long", strings.Repeat("x", 300)), attribute.String("very long", strings.Repeat("y", 20_000)),
	{Key: "bytes", Value: attribute.ByteSliceValue([]byte{0, 1, 255})},
	{Key: "list", Value: attribute.SliceValue(attribute.IntValue(1), attribute.StringValue("two"), attribute.Value{})},
	{Key: "map", Value: attribute.MapValue(attribute.Int("a", 1), attribute.KeyValue{Key: "b", Value: attribute.MapValue(attribute.Bool("c", true))})},
}

func TestSameAsOfficialExporters(t *testing.T) {
	c, ctx := newCapture(t), t.Context()
	res := resource.NewWithAttributes("https://example.com/schema", attribute.String("service.name", "test"), attribute.Int("answer", 42))
	to := &sender{client: c.Client(), endpoint: c.URL, console: slog.New(slog.DiscardHandler)}

	// Both exporters get the same spans.
	official, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(c.URL+"/v1/traces"))
	if err != nil {
		t.Fatal(err)
	}
	keep := &recorder{}
	tp := sdktrace.NewTracerProvider(sdktrace.WithResource(res), sdktrace.WithSyncer(keep), sdktrace.WithRawSpanLimits(sdktrace.SpanLimits{
		AttributeValueLengthLimit: -1, AttributeCountLimit: 30, EventCountLimit: 2, LinkCountLimit: 2, AttributePerEventCountLimit: 1, AttributePerLinkCountLimit: 1}))
	state, err := trace.ParseTraceState("vendor=value")
	if err != nil {
		t.Fatal(err)
	}
	remote := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled, TraceState: state, Remote: true})
	for i, kind := range []trace.SpanKind{trace.SpanKindInternal, trace.SpanKindServer, trace.SpanKindClient, trace.SpanKindProducer, trace.SpanKindConsumer} {
		tracer := tp.Tracer(fmt.Sprint("scope", i%2), trace.WithInstrumentationVersion("v1"), trace.WithSchemaURL("https://example.com/scope"), trace.WithInstrumentationAttributes(attribute.Bool("yes", true)))
		_, s := tracer.Start(trace.ContextWithSpanContext(ctx, remote), "with everything \xff", trace.WithSpanKind(kind), trace.WithAttributes(everyValue...),
			trace.WithLinks(trace.Link{SpanContext: remote, Attributes: everyValue[:2]}, trace.Link{SpanContext: remote.WithRemote(false)}, trace.Link{SpanContext: remote}))
		for range 3 {
			s.AddEvent("event", trace.WithAttributes(everyValue[:3]...))
		}
		for i := range 20 {
			s.SetAttributes(attribute.Int(fmt.Sprint("too many ", i), i))
		}
		s.SetStatus([]codes.Code{codes.Unset, codes.Ok, codes.Error}[i%3], "broken")
		s.End()
	}
	_, s := tp.Tracer("").Start(ctx, "") // and one with nothing
	s.End()
	if d := keep.spans[0]; d.DroppedAttributes() == 0 || d.DroppedEvents() == 0 || d.DroppedLinks() == 0 {
		t.Error("nothing was dropped: the counts are not compared")
	}
	if err := official.ExportSpans(ctx, keep.spans); err != nil {
		t.Fatal(err)
	}
	if err := (&spanExporter{sender: to}).ExportSpans(ctx, keep.spans); err != nil {
		t.Fatal(err)
	}
	same(t, c, "/v1/traces", func() *collectortrace.ExportTraceServiceRequest { return &collectortrace.ExportTraceServiceRequest{} })

	// The same metrics, read once.
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithResource(res), sdkmetric.WithReader(reader))
	sampled := trace.ContextWithSpanContext(ctx, remote)
	for i := range 2 {
		m := mp.Meter(fmt.Sprint("meter", i), metric.WithInstrumentationVersion("v2"))
		with := metric.WithAttributes(attribute.String("route", "/x"), attribute.Int("code", 200))
		ints, err1 := m.Int64Counter("ints", metric.WithUnit("{thing}"), metric.WithDescription("things"))
		floats, err2 := m.Float64UpDownCounter("floats")
		gauge, err3 := m.Int64Gauge("gauge")
		fgauge, err4 := m.Float64Gauge("fgauge")
		hist, err5 := m.Float64Histogram("hist", metric.WithUnit("s"))
		ihist, err6 := m.Int64Histogram("ihist", metric.WithExplicitBucketBoundaries(1, 10))
		for _, err := range []error{err1, err2, err3, err4, err5, err6} {
			if err != nil {
				t.Fatal(err)
			}
		}
		ints.Add(sampled, 3, with, metric.WithAttributes(attribute.String("other", "series")))
		ints.Add(ctx, 0, with)
		floats.Add(sampled, -1.5, with)
		gauge.Record(ctx, -9, with)
		fgauge.Record(ctx, 0)
		hist.Record(sampled, 0.2, with)
		hist.Record(sampled, 7000, with)
		ihist.Record(sampled, 5)
	}
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		t.Fatal(err)
	}
	om, err := otlpmetrichttp.New(ctx, otlpmetrichttp.WithEndpointURL(c.URL+"/v1/metrics"))
	if err != nil {
		t.Fatal(err)
	}
	if err := om.Export(ctx, &rm); err != nil {
		t.Fatal(err)
	}
	if err := (&metricExporter{sender: to}).Export(ctx, &rm); err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(c.all("/v1/metrics")[0], []byte{0x2a, 16, 1, 0, 0}) {
		t.Error("no exemplar was compared")
	}
	same(t, c, "/v1/metrics", func() *collectormetrics.ExportMetricsServiceRequest {
		return &collectormetrics.ExportMetricsServiceRequest{}
	})

	// And the same log records.
	records := &recorder{}
	lp := sdklog.NewLoggerProvider(sdklog.WithResource(res), sdklog.WithAttributeCountLimit(22), sdklog.WithProcessor(sdklog.NewSimpleProcessor(records)))
	for i := range 4 {
		var r log.Record
		r.SetTimestamp(time.Unix(1_700_000_000, int64(i)))
		r.SetSeverity([]log.Severity{0, log.SeverityInfo, log.SeverityWarn3, log.SeverityFatal4}[i])
		r.SetSeverityText("text")
		r.SetEventName("event")
		r.SetBody(everyValue[len(everyValue)-1-i].Value)
		r.AddAttributes(everyValue...)
		r.AddAttributes(attribute.Int("one", 1), attribute.Int("two too many", 2), attribute.Int("three", 3))
		lp.Logger(fmt.Sprint("logger", i%2)).Emit(sampled, r)
	}
	lp.Logger("logger0").Emit(ctx, log.Record{})
	ol, err := otlploghttp.New(ctx, otlploghttp.WithEndpointURL(c.URL+"/v1/logs"))
	if err != nil {
		t.Fatal(err)
	}
	if err := ol.Export(ctx, records.logs); err != nil {
		t.Fatal(err)
	}
	if err := (&logExporter{sender: to}).Export(ctx, records.logs); err != nil {
		t.Fatal(err)
	}
	same(t, c, "/v1/logs", func() *collectorlogs.ExportLogsServiceRequest { return &collectorlogs.ExportLogsServiceRequest{} })
}

type recorder struct {
	spans []sdktrace.ReadOnlySpan
	logs  []sdklog.Record
}

func (r *recorder) ExportSpans(_ context.Context, s []sdktrace.ReadOnlySpan) error {
	r.spans = append(r.spans, s...)
	return nil
}
func (r *recorder) Export(_ context.Context, l []sdklog.Record) error {
	for _, l := range l {
		r.logs = append(r.logs, l.Clone())
	}
	return nil
}
func (r *recorder) Shutdown(context.Context) error   { return nil }
func (r *recorder) ForceFlush(context.Context) error { return nil }

// console collects the lines a service would print.
type console struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (c *console) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.b.Write(p)
}

func (c *console) count(text string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return strings.Count(c.b.String(), text)
}

func begin(t *testing.T, endpoint string) (*console, func(context.Context) error) {
	t.Helper()
	t.Setenv("OTLP_ENDPOINT", endpoint)
	t.Setenv("OTEL_SDK_DISABLED", "")
	t.Setenv("POD_NAME", "test-0")
	c := &console{}
	stop, err := start(t.Context(), "test", slog.NewJSONHandler(c, nil), &http.Client{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return c, stop
}

func TestStartSendsEverything(t *testing.T) {
	c := newCapture(t)
	out, stop := begin(t, c.URL)
	ctx, span := otel.Tracer("test").Start(t.Context(), "work", Code(0))
	slog.InfoContext(ctx, "hello", "n", 1)
	slog.With("a", 1).WithGroup("g").DebugContext(ctx, "the console hides this")
	span.End()
	if err := stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if out.count(`"msg":"hello","service":"test","pod":"test-0","n":1`) != 1 {
		t.Errorf("console: %s", out.b.String())
	}
	var logs collectorlogs.ExportLogsServiceRequest
	if err := proto.Unmarshal(c.all("/v1/logs")[0], &logs); err != nil {
		t.Fatal(err)
	}
	id := span.SpanContext().TraceID()
	if r := logs.ResourceLogs[0].ScopeLogs[0].LogRecords[0]; !bytes.Equal(r.TraceId, id[:]) || r.Body.GetStringValue() != "hello" || len(r.Attributes) != 1 {
		t.Errorf("%v", r)
	}
	if n := len(logs.ResourceLogs[0].ScopeLogs[0].LogRecords); n != 1 || len(c.all("/v1/logs")) != 1 {
		t.Errorf("%d records, more than the console has", n)
	}

	var ms collectormetrics.ExportMetricsServiceRequest
	all := c.all("/v1/metrics")
	if err := proto.Unmarshal(all[len(all)-1], &ms); err != nil {
		t.Fatal(err)
	}
	got := map[string]*metricspb.Metric{}
	for _, m := range ms.ResourceMetrics[0].ScopeMetrics[0].Metrics {
		got[m.Name] = m
	}
	for _, name := range []string{"go.memory.used", "go.memory.heap.live", "go.memory.gc.goal", "go.memory.allocated", "go.goroutine.count"} {
		if v := got[name].GetSum().GetDataPoints(); len(v) == 0 || v[0].GetAsInt() <= 0 && name != "go.memory.heap.live" {
			t.Errorf("%s: %v", name, v)
		}
	}
	if up := got["process.uptime"].GetGauge().GetDataPoints()[0].GetAsDouble(); up <= 0 || up > 60 {
		t.Errorf("uptime %v", up)
	}
	attrs := map[string]string{}
	for _, kv := range ms.ResourceMetrics[0].Resource.Attributes {
		attrs[kv.Key] = kv.Value.GetStringValue()
	}
	if attrs["service.name"] != "test" || attrs["service.instance.id"] != "test-0" || attrs["service.version"] == "" ||
		attrs["process.runtime.version"] != runtime.Version() || attrs["telemetry.sdk.language"] != "go" {
		t.Errorf("%v", attrs)
	}
}

func TestRuntimeCountsPauses(t *testing.T) {
	r := newRuntime()
	read := func() metricdata.HistogramDataPoint[float64] {
		sm, err := r.Produce(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range sm[0].Metrics {
			if h, ok := m.Data.(metricdata.Histogram[float64]); ok && m.Name == "go.memory.gc.pause.duration" {
				return h.DataPoints[0]
			}
		}
		t.Fatal("no pauses")
		panic("unreachable")
	}
	before := read()
	runtime.GC()
	after := read()
	sum := uint64(0)
	for _, n := range after.BucketCounts {
		sum += n
	}
	if after.Count <= before.Count || sum != after.Count || len(after.BucketCounts) != len(after.Bounds)+1 {
		t.Errorf("before %+v, after %+v", before, after)
	}
}

// Without the telemetry service the application must not wait, must not keep
// more and more memory, and must say so once.
func TestTelemetryDown(t *testing.T) {
	c := newCapture(t)
	refuse := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
	c.answer.Store(&refuse)
	out, stop := begin(t, c.URL)
	defer func() { _ = stop(t.Context()) }()

	tracer := otel.Tracer("test")
	begun := time.Now()
	const spans = 50_000
	for range spans {
		ctx, s := tracer.Start(t.Context(), "work", Code(0))
		slog.DebugContext(ctx, "quiet")
		s.End()
	}
	if each := time.Since(begun) / spans; each > 200*time.Microsecond {
		t.Errorf("%v for each span: something waits", each)
	}
	eventually(t, "several attempts", func() bool { return c.calls.Load() > 6 })
	if n := out.count("cannot send telemetry"); n != 1 {
		t.Errorf("said %d times that telemetry is gone", n)
	}

	c.answer.Store(nil) // it comes back
	eventually(t, "spans that waited", func() bool { return len(c.all("/v1/traces")) > 0 })
	eventually(t, "the good news", func() bool { return out.count("sending telemetry again") == 1 })
	// The queue may still be full at the instant the news arrives, and a full
	// queue drops what comes next. A service goes on working, so this does too.
	eventually(t, "a new span", func() bool {
		_, s := tracer.Start(t.Context(), "after the outage")
		s.End()
		for _, b := range c.all("/v1/traces") {
			if bytes.Contains(b, []byte("after the outage")) {
				return true
			}
		}
		return false
	})
	kept := 0
	for _, b := range c.all("/v1/traces") {
		kept += bytes.Count(b, []byte("code.line.number"))
	}
	if kept == 0 || kept > 4096 {
		t.Errorf("%d spans waited for the end of the outage", kept)
	}
}

// A telemetry pod that restarts first resets connections, then refuses new
// ones. What a service did and said meanwhile must arrive afterwards.
func TestRestartOfTelemetryLosesNothing(t *testing.T) {
	c := newCapture(t)
	addr := c.Listener.Addr().String()
	reset := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		if tcp, ok := conn.(*net.TCPConn); ok {
			_ = tcp.SetLinger(0)
		}
		_ = conn.Close()
	})
	c.answer.Store(&reset)
	_, stop := begin(t, c.URL)
	defer func() { _ = stop(t.Context()) }()
	say := func(what string) {
		_, s := otel.Tracer("test").Start(t.Context(), "span "+what)
		slog.Warn("log " + what)
		s.End()
	}
	say("at the reset")
	eventually(t, "resets", func() bool { return c.calls.Load() >= 3 })
	c.Close()
	say("while refused")
	// Long enough for the batch to be sent and refused more than once.
	time.Sleep(3 * batchEvery)

	back, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	again := &capture{bodies: map[string][][]byte{}}
	again.Server = httptest.NewUnstartedServer(c.Config.Handler)
	c.answer.Store(nil)
	_ = again.Listener.Close()
	again.Listener = back
	again.Start()
	defer again.Close()
	for path, kind := range map[string]string{"/v1/traces": "span ", "/v1/logs": "log "} {
		for _, what := range []string{"at the reset", "while refused"} {
			eventually(t, kind+what, func() bool { return bytes.Contains(bytes.Join(c.all(path), nil), []byte(kind+what)) })
		}
	}
}

func TestStopIsBoundedWithoutTelemetry(t *testing.T) {
	var release chan struct{}
	for name, h := range map[string]http.HandlerFunc{
		"hangs":   func(http.ResponseWriter, *http.Request) { <-release },
		"refuses": func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) },
	} {
		t.Run(name, func(t *testing.T) {
			c := newCapture(t)
			release = make(chan struct{})
			t.Cleanup(func() { close(release) }) // before the server closes
			c.answer.Store(&h)
			_, stop := begin(t, c.URL)
			for range 5_000 { // several batches, each with its own patience
				_, s := otel.Tracer("test").Start(t.Context(), "work")
				s.End()
				slog.Warn("message")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
			defer cancel()
			begun := time.Now()
			if err := stop(ctx); err == nil {
				t.Error("everything was lost and nobody knows")
			}
			if took := time.Since(begun); took > time.Second {
				t.Errorf("stopping took %v", took)
			}
		})
	}
}

func TestSend(t *testing.T) {
	c := newCapture(t)
	s := &sender{client: c.Client(), endpoint: c.URL, console: slog.New(slog.DiscardHandler)}
	for _, tc := range []struct {
		status  int
		patient bool
		calls   int64
	}{
		{http.StatusBadRequest, true, 1},            // it will not get better
		{http.StatusRequestEntityTooLarge, true, 1}, //
		{http.StatusServiceUnavailable, false, 1},   // metrics
		{http.StatusServiceUnavailable, true, 2},    //
		{http.StatusTooManyRequests, true, 2},       //
	} {
		c.calls.Store(0)
		h := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if c.calls.Load() == 1 {
				w.WriteHeader(tc.status)
			}
		})
		c.answer.Store(&h)
		err := s.send(t.Context(), "/v1/traces", nil, tc.patient)
		if (err == nil) != (tc.calls == 2) || c.calls.Load() != tc.calls {
			t.Errorf("%+v: %v after %d calls", tc, err, c.calls.Load())
		}
	}
	answer, err := proto.Marshal(&collectortrace.ExportTraceServiceResponse{PartialSuccess: &collectortrace.ExportTracePartialSuccess{RejectedSpans: 3, ErrorMessage: "too old"}})
	if err != nil {
		t.Fatal(err)
	}
	if got := refusal(answer); got != "too old" {
		t.Errorf("%q", got)
	}
	if got := refusal([]byte("\xff\xff garbage")); got != "" {
		t.Errorf("%q", got)
	}
}

func TestCodePointsToTheCaller(t *testing.T) {
	keep := &recorder{}
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSyncer(keep)).Tracer("test")
	var want [2]int
	for range 2 { // the second time from the cache
		_, _, want[0], _ = runtime.Caller(0)
		_, s := tracer.Start(t.Context(), "direct", Code(0))
		s.End()
		_, s = tracer.Start(t.Context(), "through a helper", func() trace.SpanStartEventOption { return Code(1) }())
		s.End()
	}
	want[0]++
	want[1] = want[0] + 2
	for i, s := range keep.spans {
		got := map[string]string{}
		for _, kv := range s.Attributes() {
			got[string(kv.Key)] = kv.Value.String()
		}
		if got["code.file.path"] != "internal/otelx/otelx_test.go" || got["code.function.name"] != scope+".TestCodePointsToTheCaller" || got["code.line.number"] != fmt.Sprint(want[i%2]) {
			t.Errorf("%s: %v, want line %d", s.Name(), got, want[i%2])
		}
		if filepath.IsAbs(got["code.file.path"]) {
			t.Errorf("not relative: %s", got["code.file.path"])
		}
	}
}

func BenchmarkSpan(b *testing.B) {
	tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(&recorder{}))
	tracer := tp.Tracer("test")
	b.ReportAllocs()
	for b.Loop() {
		_, s := tracer.Start(b.Context(), "work", Code(0))
		s.End()
	}
}

func BenchmarkCode(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		_ = Code(0)
	}
}

func BenchmarkRuntime(b *testing.B) {
	r := newRuntime()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := r.Produce(b.Context()); err != nil {
			b.Fatal(err)
		}
	}
}
