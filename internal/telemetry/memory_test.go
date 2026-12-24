package telemetry

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"runtime/debug"
	"testing"
	"time"

	collectorlogs "go.opentelemetry.io/proto/slim/otlp/collector/logs/v1"
	collectormetrics "go.opentelemetry.io/proto/slim/otlp/collector/metrics/v1"
	collectortrace "go.opentelemetry.io/proto/slim/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/slim/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/slim/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/slim/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/slim/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/slim/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

// The default budget has to fit the 128 MiB of the pod with all three stores
// full, more data coming in and somebody asking heavy questions.
func TestDefaultBudgetFitsThePod(t *testing.T) {
	if testing.Short() {
		t.Skip("fills 48 MiB")
	}
	const pod = 128 << 20
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(pod * 8 / 10)) // what the runtime sets
	runtime.GC()

	now := time.Now()
	s, err := New(Config{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	otlp, api := s.Receiver(), s.API()
	call := func(h http.Handler, r *http.Request) {
		t.Helper()
		w := httptest.NewRecorder()
		if h.ServeHTTP(w, r); w.Code != 200 {
			t.Fatalf("%s: %d %.200s", r.URL, w.Code, w.Body)
		}
	}
	send := func(path string, m proto.Message) {
		t.Helper()
		body, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
		r.Header.Set("Content-Type", typeProtobuf)
		call(otlp, r)
	}
	rnd := rand.New(rand.NewPCG(1, 2))
	id := func(n int) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(rnd.Uint32())
		}
		return b
	}
	res := &resourcepb.Resource{Attributes: attrs("service.name", "payments-api", "service.instance.id", "payments-api-0")}

	var worst uint64
	for round := range 66 {
		now = now.Add(5 * time.Second)
		at := uint64(now.UnixNano())
		for range 9 {
			spans := make([]*tracepb.Span, 0, 100)
			records := make([]*logspb.LogRecord, 0, 100)
			for range 25 {
				trace, root := id(16), id(8)
				for i := range 4 {
					sp := &tracepb.Span{TraceId: trace, SpanId: id(8), ParentSpanId: root, Name: fmt.Sprint("step ", i), StartTimeUnixNano: at, EndTimeUnixNano: at + uint64(rnd.IntN(1e9)),
						Attributes: attrs("payment.id", fmt.Sprintf("%x", id(16)), "db.query.text", "select amount, currency from payments.payments where id = $1 for update", "code.file.path", "internal/payments/api/server.go")}
					if i == 0 {
						sp.SpanId, sp.ParentSpanId = root, nil
						sp.Status = &tracepb.Status{Code: tracepb.Status_StatusCode(rnd.IntN(3))}
					}
					spans = append(spans, sp)
					records = append(records, &logspb.LogRecord{TimeUnixNano: at, TraceId: trace, SeverityNumber: 9, Attributes: attrs("payment_id", fmt.Sprintf("%x", id(16))),
						Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: fmt.Sprintf("payment %x moved to the next state", id(16))}}})
				}
			}
			send("/v1/traces", &collectortrace.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{Resource: res, ScopeSpans: []*tracepb.ScopeSpans{{Spans: spans}}}}})
			send("/v1/logs", &collectorlogs.ExportLogsServiceRequest{ResourceLogs: []*logspb.ResourceLogs{{Resource: res, ScopeLogs: []*logspb.ScopeLogs{{LogRecords: records}}}}})
		}
		// 11 metrics with 1000 series each: over the limit of series.
		for m := range 11 {
			points := make([]*metricspb.NumberDataPoint, 0, 4_000)
			for i := range 1_000 {
				labels := attrs("http.route", fmt.Sprint("/route/", i), "http.request.method", "POST", "http.response.status_code", "200")
				for k := range 4 {
					points = append(points, &metricspb.NumberDataPoint{Attributes: labels, TimeUnixNano: at + uint64(k)*1e9, Value: &metricspb.NumberDataPoint_AsDouble{AsDouble: rnd.Float64()}})
				}
			}
			send("/v1/metrics", &collectormetrics.ExportMetricsServiceRequest{ResourceMetrics: []*metricspb.ResourceMetrics{{Resource: res,
				ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: []*metricspb.Metric{{Name: fmt.Sprint("load.", m), Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: points}}}}}}}}})
		}
		s.traces.Maintain()
		s.collect(now)
		s.series.Maintain()
		s.rules.Tick(t.Context(), now)
		if round%5 == 4 {
			call(api, httptest.NewRequest(http.MethodGet, "/api/traces?limit=1000&error=true", nil))
			call(api, httptest.NewRequest(http.MethodGet, "/api/logs?limit=1000", nil))
			call(api, httptest.NewRequest(http.MethodGet, "/api/v1/query?query="+url.QueryEscape(`topk(5, sum by (http_route) ({__name__=~"load_[0-4]"})) + on () group_left () count(quantile_over_time(0.9, load_1[5m]))`), nil))
		}
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		worst = max(worst, m.Sys-m.HeapReleased)
	}
	tr, lg, ms := s.traces.Stats(), s.logs.Stats(), s.series.Stats()
	t.Logf("%s: %d MiB at most; traces %.1f MiB, logs %.1f, metrics %.1f", runtime.GOARCH, worst>>20, float64(tr.Bytes)/(1<<20), float64(lg.Bytes)/(1<<20), float64(ms.Bytes)/(1<<20))
	if len(tr.Evicted) == 0 || lg.Evicted == 0 || ms.Evicted == 0 || ms.Rejected["series_limit"] == 0 {
		t.Errorf("a store was not full: %+v %+v %+v", tr, lg, ms)
	}
	if worst > pod {
		t.Errorf("%d MiB do not fit", worst>>20)
	}
}
