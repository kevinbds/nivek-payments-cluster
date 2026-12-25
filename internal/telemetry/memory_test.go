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
	"runtime/metrics"
	"sync"
	"testing"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/model"
	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/series"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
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
// full, more data coming in and somebody asking the heaviest questions.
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

	// 25 traces and as many logs as spans.
	payments := func() ([]*tracepb.ResourceSpans, []*logspb.ResourceLogs) {
		at := uint64(now.UnixNano())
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
		return []*tracepb.ResourceSpans{{Resource: res, ScopeSpans: []*tracepb.ScopeSpans{{Spans: spans}}}},
			[]*logspb.ResourceLogs{{Resource: res, ScopeLogs: []*logspb.ScopeLogs{{LogRecords: records}}}}
	}
	// 11 metrics with 1000 series each: over the limit of series.
	const every = 5 * time.Second / 4
	load := func(m int) []*metricspb.ResourceMetrics {
		points := make([]*metricspb.NumberDataPoint, 0, 4_000)
		for i := range 1_000 {
			labels := attrs("http.route", fmt.Sprint("/route/", i), "http.request.method", "POST", "http.response.status_code", "200")
			for k := range 4 {
				points = append(points, &metricspb.NumberDataPoint{Attributes: labels, TimeUnixNano: uint64(now.Add(time.Duration(k) * every).UnixNano()), Value: &metricspb.NumberDataPoint_AsDouble{AsDouble: rnd.Float64()}})
			}
		}
		return []*metricspb.ResourceMetrics{{Resource: res,
			ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: []*metricspb.Metric{{Name: fmt.Sprint("load.", m), Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: points}}}}}}}}
	}
	// round is what the platform sends in five seconds, and what the service does
	// with it.
	round := func() {
		now = now.Add(5 * time.Second)
		for range 9 {
			spans, records := payments()
			send("/v1/traces", &collectortrace.ExportTraceServiceRequest{ResourceSpans: spans})
			send("/v1/logs", &collectorlogs.ExportLogsServiceRequest{ResourceLogs: records})
		}
		for m := range 11 {
			send("/v1/metrics", &collectormetrics.ExportMetricsServiceRequest{ResourceMetrics: load(m)})
		}
		s.traces.Maintain()
		s.collect(now)
		s.series.Maintain()
		s.rules.Tick(t.Context(), now)
	}

	peak := watchMemory(t)
	round()
	// Reading minutes of requests is what takes time here, and proves nothing
	// that a few of them do not. So the stores get most of their data directly.
	const rounds = 60
	begin := now
	for range rounds {
		now = now.Add(5 * time.Second)
		for range 9 {
			spans, records := payments()
			var d model.Decoder
			list, _ := d.Spans(spans)
			s.traces.Add(list)
			s.logs.Add(d.Logs(records, 0))
		}
		s.traces.Maintain()
	}
	q, err := s.series.Querier(0, now.UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	loads := q.Select(t.Context(), false, &storage.SelectHints{End: now.UnixMilli(), Func: series.LabelsOnly}, labels.MustNewMatcher(labels.MatchRegexp, "__name__", "load_.*"))
	known, point := 0, make([]series.Sample, rounds*4)
	for ; loads.Next(); known++ {
		for i := range point {
			point[i] = series.Sample{Labels: loads.At().Labels(), T: begin.Add(5*time.Second + time.Duration(i)*every).UnixMilli(), V: rnd.Float64()}
		}
		if reason := s.series.AppendOwn(point...); reason != "" {
			t.Fatal(reason)
		}
	}

	for range 2 {
		round()
	}
	call(api, httptest.NewRequest(http.MethodGet, "/api/traces?limit=1000&error=true", nil))
	call(api, httptest.NewRequest(http.MethodGet, "/api/logs?limit=1000", nil))
	call(api, httptest.NewRequest(http.MethodGet, "/api/v1/query?query="+url.QueryEscape(`topk(5, sum by (http_route) ({__name__=~"load_[0-4]"})) + on () group_left () count(quantile_over_time(0.9, load_1[5m]))`), nil))
	asked := peak()
	// The largest answers the limits allow, as many as may run at a time.
	points := maxQuerySamples / known
	var wg sync.WaitGroup
	for range parallelQueries {
		wg.Go(func() {
			w := &sink{header: http.Header{}}
			api.ServeHTTP(w, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/v1/query_range?query=%s&start=%d&end=%d&step=1",
				url.QueryEscape(`{__name__=~"load_.*"}`), now.Unix()-int64(points)+1, now.Unix()), nil))
			if w.code != 200 || w.size < 20<<20 {
				t.Errorf("status %d with %d MiB: not the largest answer", w.code, w.size>>20)
			}
		})
	}
	wg.Wait()
	answered := peak()
	// The requests that grow most, as many as may come at a time: every span is as
	// small as it can be and a trace of its own.
	var dense [parallelReceives][]byte
	for i := range dense {
		spans := make([]*tracepb.Span, (maxDecoded-1_000)/messageSize((&tracepb.Span{}).ProtoReflect().Descriptor()))
		for i := range spans {
			spans[i] = &tracepb.Span{TraceId: id(16), SpanId: id(8)}
		}
		in := &collectortrace.ExportTraceServiceRequest{ResourceSpans: []*tracepb.ResourceSpans{{ScopeSpans: []*tracepb.ScopeSpans{{Spans: spans}}}}}
		body, err := proto.Marshal(in)
		if err != nil {
			t.Fatal(err)
		}
		if size := decodedSize(body, false, in.ProtoReflect().Descriptor()); size > maxDecoded || size < maxDecoded*9/10 {
			t.Fatalf("not the densest request: %d", size)
		}
		dense[i] = zip(t, body)
	}
	for _, body := range dense {
		wg.Go(func() {
			w := &sink{header: http.Header{}}
			r := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(body))
			r.Header.Set("Content-Type", typeProtobuf)
			r.Header.Set("Content-Encoding", "gzip")
			if otlp.ServeHTTP(w, r); w.code != 200 {
				t.Errorf("a dense request: status %d", w.code)
			}
		})
	}
	wg.Wait()

	worst := peak()
	tr, lg, ms := s.traces.Stats(), s.logs.Stats(), s.series.Stats()
	t.Logf("%s: %d MiB at most, %d before the dense requests, %d before the largest queries; traces %.1f MiB, logs %.1f, metrics %.1f", runtime.GOARCH,
		worst>>20, answered>>20, asked>>20, float64(tr.Bytes)/(1<<20), float64(lg.Bytes)/(1<<20), float64(ms.Bytes)/(1<<20))
	if len(tr.Evicted) == 0 || lg.Evicted == 0 || ms.Evicted == 0 || ms.Rejected["series_limit"] == 0 {
		t.Errorf("a store was not full: %+v %+v %+v", tr, lg, ms)
	}
	if worst > pod {
		t.Errorf("%d MiB do not fit", worst>>20)
	}
}

// sink is a client that reads everything and keeps nothing.
type sink struct {
	header     http.Header
	code, size int
}

func (w *sink) Header() http.Header  { return w.header }
func (w *sink) WriteHeader(code int) { w.code = code }
func (w *sink) Write(b []byte) (int, error) {
	if w.code == 0 {
		w.code = http.StatusOK
	}
	w.size += len(b)
	return len(b), nil
}

// watchMemory looks at what the process has from the system every millisecond,
// because a peak lasts only as long as one answer.
func watchMemory(t *testing.T) (peak func() uint64) {
	var mu sync.Mutex
	var worst uint64
	look := func() uint64 {
		mu.Lock()
		defer mu.Unlock()
		m := []metrics.Sample{{Name: "/memory/classes/total:bytes"}, {Name: "/memory/classes/heap/released:bytes"}}
		metrics.Read(m)
		worst = max(worst, m[0].Value.Uint64()-m[1].Value.Uint64())
		return worst
	}
	tick := time.NewTicker(time.Millisecond)
	go func() {
		for {
			select {
			case <-t.Context().Done():
				tick.Stop()
				return
			case <-tick.C:
				look()
			}
		}
	}()
	return look
}
