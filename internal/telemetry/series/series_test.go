package series

import (
	"context"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"go.opentelemetry.io/otel/trace"
	commonpb "go.opentelemetry.io/proto/slim/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/slim/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/slim/otlp/resource/v1"
)

const (
	cumulative = metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE
	delta      = metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA
)

// base is on a round minute so the expected values are easy to read.
var base = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

// lab is a store with a clock the test moves and the real query engine.
type lab struct {
	t      testing.TB
	now    time.Time
	store  *Store
	writer *Writer
	engine *promql.Engine
}

func newLab(t testing.TB, lim Limits) *lab {
	l := &lab{t: t, now: base}
	l.store = New(lim, func() time.Time { return l.now })
	l.writer = NewWriter(l.store)
	l.engine = promql.NewEngine(promql.EngineOpts{MaxSamples: 10_000_000, Timeout: time.Minute, LookbackDelta: 5 * time.Minute,
		EnableAtModifier: true, EnableNegativeOffset: true, Parser: parser.NewParser(parser.Options{})})
	return l
}

func (l *lab) at(seconds float64) time.Time {
	return base.Add(time.Duration(seconds * float64(time.Second)))
}

func (l *lab) put(name string, seconds, v float64, kind Kind, kv ...string) string {
	l.t.Helper()
	at := l.at(seconds)
	if at.After(l.now) {
		l.now = at
	}
	reason, _ := l.store.Append(Sample{Labels: labels.FromStrings(append([]string{"__name__", name}, kv...)...), T: at.UnixMilli(), V: v, Kind: kind})
	return reason
}

// query evaluates and returns "labels" to value.
func (l *lab) query(expr string, seconds float64) map[string]float64 {
	l.t.Helper()
	q, err := l.engine.NewInstantQuery(context.Background(), l.store, nil, expr, l.at(seconds))
	if err != nil {
		l.t.Fatal(err)
	}
	defer q.Close()
	res := q.Exec(context.Background())
	vec, err := res.Vector()
	if err != nil {
		l.t.Fatalf("%s: %v", expr, err)
	}
	out := map[string]float64{}
	for _, s := range vec {
		out[s.Metric.String()] = s.F
	}
	return out
}

func (l *lab) want(expr string, seconds float64, want map[string]float64) {
	l.t.Helper()
	got := l.query(expr, seconds)
	ok := len(got) == len(want)
	for k, v := range want {
		g, found := got[k]
		ok = ok && found && math.Abs(g-v) <= 1e-9*max(1, math.Abs(v))
	}
	if !ok {
		l.t.Errorf("%s at %vs\n got %v\nwant %v", expr, seconds, got, want)
	}
}

func kvs(kv ...string) (out []*commonpb.KeyValue) {
	for i := 0; i < len(kv); i += 2 {
		out = append(out, &commonpb.KeyValue{Key: kv[i], Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: kv[i+1]}}})
	}
	return out
}

func request(resource []*commonpb.KeyValue, ms ...*metricspb.Metric) []*metricspb.ResourceMetrics {
	return []*metricspb.ResourceMetrics{{Resource: &resourcepb.Resource{Attributes: resource}, ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: ms}}}}
}

func ns(t time.Time) uint64 { return uint64(t.UnixNano()) }

func sum(name, unit string, monotonic bool, temporality metricspb.AggregationTemporality, points ...*metricspb.NumberDataPoint) *metricspb.Metric {
	return &metricspb.Metric{Name: name, Unit: unit, Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{IsMonotonic: monotonic, AggregationTemporality: temporality, DataPoints: points}}}
}

func number(start, at time.Time, v float64, kv ...string) *metricspb.NumberDataPoint {
	p := &metricspb.NumberDataPoint{Attributes: kvs(kv...), TimeUnixNano: ns(at), Value: &metricspb.NumberDataPoint_AsDouble{AsDouble: v}}
	if !start.IsZero() {
		p.StartTimeUnixNano = ns(start)
	}
	return p
}

func TestRateAndSumByMatchHandComputedValues(t *testing.T) {
	l := newLab(t, Limits{})
	// Two pods, one sample every 10 s for a minute: +5 and +2 per sample.
	for i := range 7 {
		l.put("requests_total", float64(i*10), float64(i*5), Counter, "job", "api", "pod", "a")
		l.put("requests_total", float64(i*10), float64(i*2), Counter, "job", "api", "pod", "b")
	}
	l.want(`rate(requests_total[1m])`, 60, map[string]float64{`{job="api", pod="a"}`: 0.5, `{job="api", pod="b"}`: 0.2})
	l.want(`sum by (job) (rate(requests_total[1m]))`, 60, map[string]float64{`{job="api"}`: 0.7})
	l.want(`increase(requests_total{pod="a"}[1m])`, 60, map[string]float64{`{job="api", pod="a"}`: 30})
}

func TestCounterRestart(t *testing.T) {
	l := newLab(t, Limits{})
	// 0 10 20 30, the process restarts and loses the count, then 4 14 24.
	for i, v := range []float64{0, 10, 20, 30, 4, 14, 24} {
		l.put("requests_total", float64(i*10), v, Counter)
	}
	// 30 before the restart and 24 after it. A range excludes its left end, so
	// 61 s are needed to include the first sample.
	l.want(`increase(requests_total[61s])`, 60, map[string]float64{`{}`: 54})
	// Without it: 30-10 before, 24 after, seen over 50 s and scaled to 60.
	l.want(`increase(requests_total[1m])`, 60, map[string]float64{`{}`: 44 * 60. / 50})
	l.want(`resets(requests_total[1m])`, 60, map[string]float64{`{}`: 1})
}

func TestHistogramQuantileFromOTLP(t *testing.T) {
	l := newLab(t, Limits{})
	res := kvs("service.name", "payments-api", "service.instance.id", "api-0")
	hist := func(at time.Time, n uint64) *metricspb.Metric {
		total := 0.5 * float64(n)
		return &metricspb.Metric{Name: "http.server.request.duration", Unit: "s", Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{
			AggregationTemporality: cumulative, DataPoints: []*metricspb.HistogramDataPoint{{Attributes: kvs("http.route", "/payments"),
				StartTimeUnixNano: ns(base), TimeUnixNano: ns(at), Count: 10 * n, Sum: &total,
				ExplicitBounds: []float64{0.1, 0.5, 1}, BucketCounts: []uint64{5 * n, 3 * n, 2 * n, 0}}}}}}
	}
	for i := uint64(0); i <= 6; i++ {
		l.now = l.at(float64(i * 10))
		if rep := l.writer.Write(request(res, hist(l.now, i))); rep.Rejected != 0 {
			t.Fatal(rep.Message())
		}
	}
	// Per second: 0.5 up to 0.1 s, 0.8 up to 0.5 s, 1.0 up to 1 s.
	// p90 is the 0.9th of 1.0: halfway between 0.5 and 1. p50 is the first bound.
	id := `{http_route="/payments", instance="api-0", job="payments-api"}`
	rate := `rate(http_server_request_duration_seconds_bucket[1m])`
	l.want(`histogram_quantile(0.9, `+rate+`)`, 60, map[string]float64{id: 0.75})
	l.want(`histogram_quantile(0.5, sum by (le) (`+rate+`))`, 60, map[string]float64{`{}`: 0.1})
	l.want(`rate(http_server_request_duration_seconds_sum[1m]) / rate(http_server_request_duration_seconds_count[1m])`, 60, map[string]float64{id: 0.05})
}

func TestNamesFollowTheSpecification(t *testing.T) {
	l := newLab(t, Limits{})
	at := l.now
	req := request(kvs("service.namespace", "shop", "service.name", "api", "service.instance.id", "api-1", "service.version", "1.2.3"),
		sum("messaging.client.consumed.messages", "{message}", true, cumulative, number(time.Time{}, at, 3, "outcome", "ack")),
		sum("queue.size", "By", false, cumulative, number(time.Time{}, at, 7)),
		&metricspb.Metric{Name: "cpu.utilization", Unit: "1", Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{
			number(time.Time{}, at, 0.5, "cpu.mode", "user", "cpu_mode", "x", "job", "not the resource")}}}})
	req[0].ScopeMetrics[0].Scope = &commonpb.InstrumentationScope{Name: "lib", Version: "v2"}
	l.writer.Write(req)
	common := `instance="api-1", job="shop/api", `
	l.want(`{job="shop/api"}`, 0, map[string]float64{
		`{__name__="messaging_client_consumed_messages_total", ` + common + `otel_scope_name="lib", otel_scope_version="v2", outcome="ack"}`: 3,
		`{__name__="queue_size_bytes", ` + common + `otel_scope_name="lib", otel_scope_version="v2"}`:                                        7,
		`{__name__="cpu_utilization_ratio", cpu_mode="user;x", ` + common + `otel_scope_name="lib", otel_scope_version="v2"}`:                0.5,
		`{__name__="target_info", ` + common + `service_version="1.2.3"}`:                                                                    1,
	})
}

func TestDeltaBecomesCumulative(t *testing.T) {
	l := newLab(t, Limits{})
	res := kvs("service.name", "api")
	for i, v := range []float64{4, 0, 6} {
		from := l.at(float64(i * 10))
		l.now = from.Add(10 * time.Second)
		l.writer.Write(request(res, sum("jobs", "", true, delta, number(from, l.now, v))))
		// The same request again, as after a lost answer, must not count twice.
		l.writer.Write(request(res, sum("jobs", "", true, delta, number(from, l.now, v))))
	}
	l.want(`jobs_total`, 30, map[string]float64{`{__name__="jobs_total", job="api"}`: 10})
	// 31 s include the zero at the start of the first interval.
	l.want(`increase(jobs_total[31s])`, 30, map[string]float64{`{job="api"}`: 10})

	// Nothing to report for so long that the series goes stale. The total stays.
	l.now = l.at(480)
	l.store.Maintain()
	l.want(`jobs_total`, 480, map[string]float64{})
	l.now = l.at(490)
	l.writer.Write(request(res, sum("jobs", "", true, delta, number(l.at(480), l.now, 3))))
	l.want(`jobs_total`, 490, map[string]float64{`{__name__="jobs_total", job="api"}`: 13})
	l.want(`max_over_time(jobs_total[10m]) - min_over_time(jobs_total[10m])`, 490, map[string]float64{`{job="api"}`: 13})
}

func TestFirstIncrementOfALabelIsVisible(t *testing.T) {
	l := newLab(t, Limits{})
	res := kvs("service.name", "processor")
	write := func(seconds float64, points ...*metricspb.NumberDataPoint) {
		l.now = l.at(seconds)
		for _, p := range points {
			p.StartTimeUnixNano, p.TimeUnixNano = ns(base.Add(-time.Hour/2)), ns(l.now)
		}
		l.writer.Write(request(res, sum("handled", "", true, cumulative, points...)))
	}
	for i := range 30 {
		write(float64(i*2), number(base, base, 100, "outcome", "ack"))
	}
	// The first dead message, a minute after the process started reporting.
	write(60, number(base, base, 100, "outcome", "ack"), number(base, base, 1, "outcome", "dead"))
	write(62, number(base, base, 100, "outcome", "ack"), number(base, base, 1, "outcome", "dead"))
	if got := l.query(`increase(handled_total{outcome="dead"}[1m])`, 62)[`{job="processor", outcome="dead"}`]; got < 0.9 {
		t.Errorf("the first dead message is invisible: increase = %v", got)
	}
	l.want(`increase(handled_total{outcome="ack"}[1m])`, 62, map[string]float64{`{job="processor", outcome="ack"}`: 0})
}

func TestSilentSeriesGoStale(t *testing.T) {
	l := newLab(t, Limits{})
	for i := range 10 {
		l.put("up", float64(i*2), 1, Gauge)
	}
	l.now = l.at(30)
	l.store.Maintain()
	l.want(`up`, 30, map[string]float64{`{__name__="up"}`: 1})
	l.now = l.at(34) // 16 s after the last report
	l.store.Maintain()
	l.want(`up`, 34, map[string]float64{})
	l.put("up", 40, 1, Gauge)
	l.want(`up`, 40, map[string]float64{`{__name__="up"}`: 1})
}

func TestOutOfOrderAndRepeatedSamples(t *testing.T) {
	l := newLab(t, Limits{})
	l.put("g", 10, 1, Gauge)
	if r := l.put("g", 10, 1, Gauge); r != "" {
		t.Errorf("repeated sample refused: %s", r)
	}
	if r := l.put("g", 5, 1, Gauge); r != ReasonOutOfOrder {
		t.Errorf("got %q", r)
	}
	if r := l.put("g", -7200, 1, Gauge); r != ReasonTooOld {
		t.Errorf("got %q", r)
	}
	if r, _ := l.store.Append(Sample{Labels: labels.FromStrings("__name__", "g"), T: l.now.Add(time.Hour).UnixMilli()}); r != ReasonFuture {
		t.Errorf("got %q", r)
	}
	if n := l.store.Stats().Rejected[ReasonOutOfOrder]; n != 1 {
		t.Errorf("counted %d", n)
	}
}

func TestCardinalityExplosionIsRefused(t *testing.T) {
	l := newLab(t, Limits{MaxSeries: 100, MaxSeriesPerMetric: 50})
	l.put("healthy", 0, 1, Gauge)
	for i := range 5_000 {
		l.put("bad", 1, 1, Gauge, "user", fmt.Sprint(i))
	}
	st := l.store.Stats()
	if st.Series != 51 || st.Refused["bad"] != (Refusals{4_950, 4_950}) || st.Rejected[ReasonMetricLimit] != 4_950 {
		t.Errorf("%+v", st)
	}
	if r := l.put("healthy", 2, 2, Gauge); r != "" {
		t.Errorf("the healthy metric was refused: %s", r)
	}
	// Thousands of different names must not grow the bookkeeping.
	for i := range 5_000 {
		l.put(fmt.Sprintf("bad_%d", i), 3, 1, Gauge)
	}
	if st = l.store.Stats(); st.Series != 100 || len(st.Refused) > maxRefusedNames+1 {
		t.Errorf("series %d, names %d", st.Series, len(st.Refused))
	}
}

func TestHistogramIsStoredWholeOrNotAtAll(t *testing.T) {
	l := newLab(t, Limits{MaxSeries: 5})
	l.put("a", 0, 1, Gauge)
	h := &metricspb.Metric{Name: "h", Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{AggregationTemporality: cumulative,
		DataPoints: []*metricspb.HistogramDataPoint{{TimeUnixNano: ns(base), Count: 1, ExplicitBounds: []float64{1, 2, 3}, BucketCounts: []uint64{1, 0, 0, 0}}}}}}
	rep := l.writer.Write(request(nil, h))
	if rep.Points != 1 || rep.Rejected != 1 || !strings.Contains(rep.Message(), ReasonSeriesLimit) {
		t.Errorf("%+v", rep)
	}
	if n := l.store.Stats().Series; n != 1 {
		t.Errorf("%d series: half a histogram was stored", n)
	}
}

// One point must not take more than its share, before or after it is refused.
func TestPointsThatDoNotFitAreRefused(t *testing.T) {
	l := newLab(t, Limits{})
	bounds, quantiles := make([]float64, 100_000), make([]*metricspb.SummaryDataPoint_ValueAtQuantile, 100_000)
	for i := range bounds {
		bounds[i], quantiles[i] = float64(i), &metricspb.SummaryDataPoint_ValueAtQuantile{Quantile: float64(i) / 1e6}
	}
	many := []*commonpb.KeyValue{}
	for i := range 10_000 {
		many = append(many, kvs(fmt.Sprint("k", i), "v")...)
	}
	long, whole := kvs("query", strings.Repeat("x", maxLabels)), kvs("query", strings.Repeat("x", maxLabels/2))
	gauge := func(name string, attrs []*commonpb.KeyValue) *metricspb.Metric {
		p := number(time.Time{}, base, 1)
		p.Attributes = attrs
		return &metricspb.Metric{Name: name, Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{p}}}}
	}
	histogram := func(bounds []float64, attrs []*commonpb.KeyValue) *metricspb.Metric {
		return &metricspb.Metric{Name: "h", Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{AggregationTemporality: cumulative,
			DataPoints: []*metricspb.HistogramDataPoint{{TimeUnixNano: ns(base), Attributes: attrs, ExplicitBounds: bounds}}}}}
	}
	summary := func(q []*metricspb.SummaryDataPoint_ValueAtQuantile, attrs []*commonpb.KeyValue) *metricspb.Metric {
		return &metricspb.Metric{Name: "s", Data: &metricspb.Metric_Summary{Summary: &metricspb.Summary{
			DataPoints: []*metricspb.SummaryDataPoint{{TimeUnixNano: ns(base), Attributes: attrs, QuantileValues: q}}}}}
	}
	for _, tc := range []struct {
		name   string
		metric *metricspb.Metric
		reason string
	}{
		{"buckets", histogram(bounds, nil), ReasonMetricLimit},
		{"quantiles", summary(quantiles, nil), ReasonMetricLimit},
		{"long label", gauge("g", long), reasonLabels},
		{"long label of a histogram", histogram(nil, long), reasonLabels},
		{"long label of a summary", summary(nil, long), reasonLabels},
		{"many labels", gauge("g", many), reasonLabels},
		{"long name", gauge(strings.Repeat("x", 1<<20), nil), "invalid_name"},
	} {
		rep := l.writer.Write(request(nil, tc.metric))
		if rep.Rejected != 1 || rep.Reasons[tc.reason] != 1 || l.store.Stats().Series != 0 {
			t.Errorf("%s: %+v, %d series", tc.name, rep, l.store.Stats().Series)
		}
	}
	if n := cap(l.writer.point); n > 3*l.store.lim.MaxSeriesPerMetric {
		t.Errorf("room for %d samples stays", n)
	}
	for _, s := range l.writer.point[:cap(l.writer.point)] {
		if s.Labels.Len() > 0 {
			t.Fatal("labels of a refused point stay")
		}
	}
	if rep := l.writer.Write(request(nil, gauge("g", whole))); rep.Rejected != 0 {
		t.Errorf("a label that fits: %+v", rep)
	}
}

func TestLongTextsAreCut(t *testing.T) {
	l := newLab(t, Limits{})
	long := strings.Repeat("x", 1<<20)
	m := sum("m", long, false, cumulative, number(time.Time{}, base, 1))
	m.Description = long
	l.writer.Write(request(kvs("service.name", long, "service.namespace", long, "service.instance.id", long, "process.command_line", long, "service.version", "1.2.3"), m))
	for name, meta := range l.writer.Metadata() {
		if len(name) > 1_000 || len(meta.Help) > 2_000 || len(meta.Unit) > 1_000 {
			t.Errorf("name of %d bytes, help of %d, unit of %d", len(name), len(meta.Help), len(meta.Unit))
		}
	}
	if st := l.store.Stats(); st.Series != 2 || st.Bytes > 10_000 {
		t.Errorf("%d series in %d bytes", st.Series, st.Bytes)
	}
	l.want(`count(target_info{service_version="1.2.3", process_command_line=""})`, 0, map[string]float64{`{}`: 1})
}

// A counter refused for some time and accepted later must not look as if
// everything it counted had just happened.
func TestReturningCounterIsNotAJump(t *testing.T) {
	l := newLab(t, Limits{MaxSeries: 1})
	res := kvs("service.name", "api")
	write := func(seconds float64, name string, v float64) {
		l.now = l.at(seconds)
		l.writer.Write(request(res, sum(name, "", true, cumulative, number(base.Add(-time.Minute), l.now, v))))
	}
	write(0, "first", 1)
	write(2, "second", 5000)
	write(4, "second", 5001)
	l.store.lim.MaxSeries = 10
	write(6, "second", 5002)
	write(8, "second", 5003)
	if got := l.query(`increase(second_total[1m])`, 8)[`{job="api"}`]; got > 10 {
		t.Errorf("increase = %v", got)
	}
}

// Losses are remembered by metric name, but not for names without end.
func TestManyLosses(t *testing.T) {
	l := newLab(t, Limits{MaxSeries: 1, Retention: 10 * time.Minute})
	l.put("first", 0, 1, Gauge)
	for i := range 3 * maxLossNames {
		l.put(fmt.Sprint("name", i), 1, 1, Counter)
	}
	if n := len(l.store.lossAt); n != maxLossNames+1 {
		t.Errorf("%d names", n)
	}
	l.store.lim.MaxSeries = 10
	p := Sample{Labels: labels.FromStrings("__name__", fmt.Sprint("name", 3*maxLossNames-1)), T: l.at(2).UnixMilli(), V: 5_000, Kind: Counter, Start: l.at(-60).UnixMilli(), Previous: base.UnixMilli()}
	l.now = l.at(2)
	l.store.Append(p)
	l.want(`count_over_time({__name__=~"name.*"}[1m])`, 2, map[string]float64{`{}`: 1}) // and no zero before it
	l.now = l.at(700)
	l.store.Maintain()
	if n := len(l.store.lossAt); n != 0 {
		t.Errorf("%d losses are older than every sample", n)
	}
}

func TestBudgetEvictsOldestSamples(t *testing.T) {
	const budget = 300 << 10
	l := newLab(t, Limits{MaxBytes: budget})
	r := rand.New(rand.NewPCG(1, 2))
	for i := range 3_000 {
		for pod := range 20 {
			l.put("noise", float64(i), r.Float64(), Gauge, "pod", fmt.Sprint(pod))
		}
		if st := l.store.Stats(); st.Bytes > budget {
			t.Fatalf("%d bytes at step %d", st.Bytes, i)
		}
	}
	if st := l.store.Stats(); st.Evicted == 0 || st.Series != 20 {
		t.Errorf("%+v", st)
	}
	l.want(`count(noise)`, 2_999, map[string]float64{`{}`: 20})
	if got := l.query(`count_over_time(noise{pod="1"}[1h])`, 2_999)[`{pod="1"}`]; got < 100 || got > 2_900 {
		t.Errorf("%v samples left", got)
	}
}

func TestRetentionAndRemovalOfDeadSeries(t *testing.T) {
	l := newLab(t, Limits{Retention: 10 * time.Minute})
	for i := range 1_200 {
		if i < 300 {
			l.put("old", float64(i), 1, Gauge)
		}
		l.put("live", float64(i), 1, Gauge)
		if i%5 == 0 {
			l.store.Maintain()
		}
	}
	st := l.store.Stats()
	if st.Series != 1 {
		t.Errorf("%d series, the dead one should be gone", st.Series)
	}
	if got := l.query(`count_over_time(live[1h])`, 1_199)[`{}`]; got < 600 || got > 600+2*samplesPerChunk {
		t.Errorf("%v samples kept", got)
	}
	l.now = l.now.Add(time.Hour)
	l.store.Maintain() // goes stale
	l.store.Maintain()
	if st = l.store.Stats(); st.Series != 0 || st.Bytes != 0 {
		t.Errorf("not empty: %+v", st)
	}
}

func TestExemplarsLeadToKeptTraces(t *testing.T) {
	l := newLab(t, Limits{})
	hist := func(at time.Time, id byte, v float64) (rep Report) {
		l.now = at
		h := &metricspb.Histogram{AggregationTemporality: cumulative, DataPoints: []*metricspb.HistogramDataPoint{{TimeUnixNano: ns(at), Count: uint64(id),
			ExplicitBounds: []float64{0.1, 1}, BucketCounts: []uint64{0, uint64(id), 0},
			Exemplars: []*metricspb.Exemplar{{TimeUnixNano: ns(at), Value: &metricspb.Exemplar_AsDouble{AsDouble: v}, TraceId: append(make([]byte, 15), id), SpanId: append(make([]byte, 7), id)}}}}}
		return l.writer.Write(request(nil, &metricspb.Metric{Name: "d", Unit: "s", Data: &metricspb.Metric_Histogram{Histogram: h}}))
	}
	var pinned []trace.TraceID
	for i := byte(1); i <= 60; i++ {
		pinned = append(pinned, hist(l.at(float64(i)*2), i, 0.5).Pinned...)
	}
	if len(pinned) != 2 { // two minutes, one per minute
		t.Errorf("pinned %d traces", len(pinned))
	}
	kept := func(id trace.TraceID) bool { return id == pinned[1] }
	sel, err := parser.NewParser(parser.Options{}).ParseMetricSelector(`d_seconds_bucket`)
	if err != nil {
		t.Fatal(err)
	}
	res := l.store.Exemplars(0, math.MaxInt64, kept, sel)
	if len(res) != 1 || res[0].SeriesLabels.Get("le") != "1" || len(res[0].Exemplars) != 1 || res[0].Exemplars[0].Labels.Get("trace_id") != pinned[1].String() {
		t.Errorf("%+v", res)
	}
}

func TestExemplarsFindTheirBucket(t *testing.T) {
	l := newLab(t, Limits{})
	h := &metricspb.HistogramDataPoint{TimeUnixNano: ns(base), Count: 9, ExplicitBounds: []float64{1, 1, 2, 4}, BucketCounts: []uint64{9, 0, 0, 0, 0}}
	for i, v := range []float64{0.5, 1, 1.5, 2, 1.7, 100, math.NaN(), math.Inf(1)} {
		at := base.Add(time.Duration(i) * time.Millisecond)
		if v == 1.7 {
			at = base // older than the one before it
		}
		h.Exemplars = append(h.Exemplars, &metricspb.Exemplar{TimeUnixNano: ns(at), Value: &metricspb.Exemplar_AsDouble{AsDouble: v}, TraceId: append(make([]byte, 15), 1), SpanId: append(make([]byte, 7), 1)})
	}
	l.writer.Write(request(nil, &metricspb.Metric{Name: "h", Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{AggregationTemporality: cumulative, DataPoints: []*metricspb.HistogramDataPoint{h}}}}))
	got := map[string]float64{}
	for _, r := range l.store.Exemplars(0, math.MaxInt64, func(trace.TraceID) bool { return true }, nil) {
		got[r.SeriesLabels.Get("le")] = r.Exemplars[0].Value
	}
	if want := map[string]float64{"1": 1, "2": 2, "+Inf": 100}; !maps.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

// Readers must see a consistent series while the writer fills its chunk. The
// race detector is what makes this test useful.
func TestQueryWhileWriting(t *testing.T) {
	l := newLab(t, Limits{})
	l.now = base.Add(10 * time.Minute)
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range 2_000 {
			l.store.Append(Sample{Labels: labels.FromStrings("__name__", "c"), T: base.UnixMilli() + int64(i*100), V: float64(i), Kind: Counter})
		}
	})
	for range 3 {
		wg.Go(func() {
			for range 50 {
				q, err := l.engine.NewInstantQuery(t.Context(), l.store, nil, `resets(c[10m])`, base.Add(5*time.Minute))
				if err != nil {
					t.Error(err)
					return
				}
				res := q.Exec(t.Context())
				if vec, err := res.Vector(); err != nil || len(vec) == 1 && vec[0].F != 0 {
					t.Errorf("%v %v", vec, err)
				}
				q.Close()
			}
		})
	}
	wg.Wait()
}

func BenchmarkWriteOTLP(b *testing.B) {
	l := newLab(b, Limits{MaxBytes: 256 << 20})
	res := kvs("service.name", "api", "service.instance.id", "api-0")
	var points []*metricspb.HistogramDataPoint
	total := 1.0
	for i := range 20 {
		points = append(points, &metricspb.HistogramDataPoint{Attributes: kvs("http.route", fmt.Sprint("/r/", i), "http.request.method", "POST", "http.response.status_code", "201"),
			Sum: &total, ExplicitBounds: []float64{.005, .01, .025, .05, .075, .1, .25, .5, .75, 1, 2.5, 5, 7.5, 10}, BucketCounts: make([]uint64, 15)})
	}
	req := request(res, &metricspb.Metric{Name: "http.server.request.duration", Unit: "s",
		Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{AggregationTemporality: cumulative, DataPoints: points}}})
	b.ReportAllocs()
	for b.Loop() {
		l.now = l.now.Add(2 * time.Second)
		for i, p := range points {
			p.TimeUnixNano, p.Count = ns(l.now), p.Count+uint64(i)
			p.BucketCounts[i%15] += uint64(i)
		}
		if rep := l.writer.Write(req); rep.Rejected > 0 {
			b.Fatal(rep.Message())
		}
	}
	b.ReportMetric(float64(b.N*20*17)/b.Elapsed().Seconds(), "samples/s")
}

// BenchmarkMemory fills the store with a million samples of a realistic mix
// and compares the accounted bytes with the heap.
func BenchmarkMemory(b *testing.B) {
	heap := func() int64 {
		runtime.GC()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return int64(m.HeapAlloc)
	}
	for b.Loop() {
		l := newLab(b, Limits{MaxBytes: 1 << 30, Retention: 24 * time.Hour})
		r := rand.New(rand.NewPCG(1, 2))
		before := heap()
		const series, steps = 1_000, 1_000
		values := make([]float64, series)
		for i := range steps {
			for s := range series {
				kind := Counter
				switch s % 4 {
				case 0: // a gauge that moves all the time
					values[s], kind = r.Float64()*1e6, Gauge
				case 1, 2: // counters that move often
					values[s] += float64(r.IntN(20))
				} // and a quarter that never changes
				// Reports are a few milliseconds off the two second grid.
				at := float64(i*2) + float64(r.IntN(8))/1000
				l.put("m", at, values[s], kind, "series", fmt.Sprint(s), "job", "payments-api", "instance", "payments-api-0", "http_route", "/payments/{id}")
			}
		}
		used := heap() - before
		runtime.KeepAlive(values)
		b.ReportMetric(float64(used)/(1<<20), "heap-MiB/Mpoint")
		b.ReportMetric(float64(l.store.Stats().Bytes)/(1<<20), "accounted-MiB/Mpoint")
	}
}
