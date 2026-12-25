package series

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/model"
	"github.com/prometheus/otlptranslator"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"go.opentelemetry.io/otel/trace"
	commonpb "go.opentelemetry.io/proto/slim/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/slim/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/slim/otlp/resource/v1"
)

const (
	maxSources    = 1_000
	sourceExpires = 10 * time.Minute
	maxNames      = 4_096
	maxHelp       = 1 << 10
	// maxLabels bounds the text of the attributes of a point, which every bucket
	// of a histogram repeats, and of a resource.
	maxLabels = 4 << 10
)

// reasonLabels refuses a point. Cutting its labels could make one series of two.
const reasonLabels = "labels_too_long"

// Writer turns OTLP metrics into series, with the names and labels of the
// OpenTelemetry specification for Prometheus: job and instance come from the
// resource, units and _total become suffixes, target_info has the rest of the
// resource and otel_scope_* say which library measured.
type Writer struct {
	store *Store

	mu      sync.Mutex
	metric  otlptranslator.MetricNamer
	label   otlptranslator.LabelNamer
	names   map[string]string // attribute to label, so each name is cleaned once
	meta    map[string]Metadata
	sources map[string]*source
	build   labels.ScratchBuilder
	point   []Sample
}

type source struct {
	previous int64 // newest sample of the reports before this one
	seen     time.Time
}

// Metadata describes a metric family, as /api/v1/metadata returns it.
type Metadata struct {
	Type string `json:"type"`
	Help string `json:"help"`
	Unit string `json:"unit"`
}

// NewWriter creates a writer for a store.
func NewWriter(s *Store) *Writer {
	return &Writer{store: s, metric: otlptranslator.NewMetricNamer("", otlptranslator.UnderscoreEscapingWithSuffixes),
		names: map[string]string{}, meta: map[string]Metadata{}, sources: map[string]*source{}, build: labels.NewScratchBuilder(16)}
}

// Report is the outcome of one request.
type Report struct {
	Points   int
	Rejected int
	Reasons  map[string]int // data points by reason
	Pinned   []trace.TraceID
}

// Message explains the refusals to the sender.
func (r *Report) Message() string {
	parts := make([]string, 0, len(r.Reasons))
	for _, k := range slices.Sorted(maps.Keys(r.Reasons)) {
		parts = append(parts, fmt.Sprintf("%s: %d", k, r.Reasons[k]))
	}
	return strings.Join(parts, ", ")
}

func (r *Report) refuse(reason string) {
	if r.Reasons == nil {
		r.Reasons = map[string]int{}
	}
	r.Rejected++
	r.Reasons[reason]++
}

// Write stores a request.
func (w *Writer) Write(in []*metricspb.ResourceMetrics) Report {
	w.mu.Lock()
	defer w.mu.Unlock()
	var rep Report
	for _, rm := range in {
		w.resource(rm, &rep)
	}
	clear(w.point[:cap(w.point)]) // or the labels of the largest point stay
	return rep
}

// scope is what every point of one instrumentation library has in common.
type scope struct {
	w        *Writer
	rep      *Report
	common   []labels.Label // job, instance, otel_scope_*
	previous int64
	newest   int64
}

func (w *Writer) resource(rm *metricspb.ResourceMetrics, rep *Report) {
	identity, info := w.identity(rm.GetResource())
	src := w.source(identity)
	newest := src.previous
	for _, sm := range rm.GetScopeMetrics() {
		sc := scope{w: w, rep: rep, common: identity, previous: src.previous, newest: newest}
		if s := sm.GetScope(); s.GetName() != "" {
			sc.common = append(slices.Clone(identity), labels.Label{Name: "otel_scope_name", Value: model.Cut(s.GetName(), model.MaxName)})
			if s.GetVersion() != "" {
				sc.common = append(sc.common, labels.Label{Name: "otel_scope_version", Value: model.Cut(s.GetVersion(), model.MaxName)})
			}
		}
		for _, m := range sm.GetMetrics() {
			sc.write(m)
		}
		newest = sc.newest
	}
	src.previous = newest
	if len(info) > 0 && newest > 0 {
		sc := scope{w: w, rep: &Report{}, common: identity}
		sc.add([]Sample{{Labels: sc.labels("target_info", info, "", ""), T: newest, V: 1}})
	}
}

// identity splits the resource into job and instance, and everything else.
func (w *Writer) identity(r *resourcepb.Resource) (id, info []labels.Label) {
	var name, namespace, instance string
	var rest []*commonpb.KeyValue
	for _, kv := range r.GetAttributes() {
		switch kv.GetKey() {
		case "service.name":
			name = model.Cut(model.Text(kv.GetValue()), model.MaxName)
		case "service.namespace":
			namespace = model.Cut(model.Text(kv.GetValue()), model.MaxName)
		case "service.instance.id":
			instance = model.Cut(model.Text(kv.GetValue()), model.MaxName)
		default:
			rest = append(rest, kv)
		}
	}
	name = cmp.Or(name, "unknown_service")
	if namespace != "" {
		name = namespace + "/" + name
	}
	if instance != "" {
		id = append(id, labels.Label{Name: "instance", Value: instance})
	}
	id = append(id, labels.Label{Name: "job", Value: name})
	info, _ = w.attributes(rest)
	return id, info
}

func (w *Writer) source(identity []labels.Label) *source {
	var key strings.Builder
	for _, l := range identity {
		key.WriteString(l.Value)
		key.WriteByte(0)
	}
	now := w.store.now()
	src := w.sources[key.String()]
	if src == nil {
		if len(w.sources) >= maxSources {
			maps.DeleteFunc(w.sources, func(_ string, s *source) bool { return now.Sub(s.seen) > sourceExpires })
		}
		src = &source{}
		if len(w.sources) < maxSources {
			w.sources[key.String()] = src
		}
	}
	src.seen = now
	return src
}

// attributes converts names and values, sorted by label name. When two names
// become the same label, the values are joined in the order of the original
// names, as the specification says. It leaves out what does not fit in
// maxLabels, and then whole is false.
func (w *Writer) attributes(kvs []*commonpb.KeyValue) (out []labels.Label, whole bool) {
	if len(kvs) == 0 {
		return nil, true
	}
	if !slices.IsSortedFunc(kvs, compareKeys) {
		kvs = slices.SortedStableFunc(slices.Values(kvs), compareKeys)
	}
	out, whole = make([]labels.Label, 0, len(kvs)+4), true
	left := maxLabels
	for _, kv := range kvs {
		text := model.Text(kv.GetValue())
		size := len(kv.GetKey()) + len(text)
		if size > left {
			whole = false
			continue
		}
		left -= size
		name := w.labelName(kv.GetKey())
		if name == "" || text == "" {
			continue
		}
		if i := slices.IndexFunc(out, func(l labels.Label) bool { return l.Name == name }); i >= 0 {
			out[i].Value += ";" + text
			continue
		}
		out = append(out, labels.Label{Name: name, Value: text})
	}
	return out, whole
}

func compareKeys(a, b *commonpb.KeyValue) int { return strings.Compare(a.GetKey(), b.GetKey()) }

func (w *Writer) labelName(key string) string {
	if name, ok := w.names[key]; ok {
		return name
	}
	name, err := w.label.Build(key)
	if err != nil || strings.HasPrefix(name, "__") {
		name = "" // reserved for the database itself
	}
	if len(w.names) < maxNames && len(key) <= model.MaxName {
		w.names[strings.Clone(key)] = name
	}
	return name
}

// labels joins the common labels, the attributes of the point and one extra
// label. The resource wins when an attribute has the same name.
func (sc *scope) labels(name string, attrs []labels.Label, extra, extraValue string) labels.Labels {
	b := &sc.w.build
	b.Reset()
	b.Add(labels.MetricName, name)
	for _, l := range sc.common {
		b.Add(l.Name, l.Value)
	}
	for _, l := range attrs {
		if l.Name != extra && !slices.ContainsFunc(sc.common, func(c labels.Label) bool { return c.Name == l.Name }) {
			b.Add(l.Name, l.Value)
		}
	}
	if extra != "" {
		b.Add(extra, extraValue)
	}
	b.Sort()
	return b.Labels()
}

func (sc *scope) add(point []Sample) {
	sc.rep.Points++
	reason, pinned := sc.w.store.Append(point...)
	if reason != "" {
		sc.rep.refuse(reason)
		return
	}
	sc.rep.Pinned = append(sc.rep.Pinned, pinned...)
	sc.newest = max(sc.newest, point[0].T)
}

func (sc *scope) write(m *metricspb.Metric) {
	points := len(m.GetGauge().GetDataPoints()) + len(m.GetSum().GetDataPoints()) + len(m.GetHistogram().GetDataPoints()) +
		len(m.GetExponentialHistogram().GetDataPoints()) + len(m.GetSummary().GetDataPoints())
	if _, err := sc.w.metric.Build(otlptranslator.Metric{Name: m.GetName()}); err != nil || len(m.GetName()) > model.MaxName {
		sc.refuse(points, "invalid_name")
		return
	}
	switch data := m.GetData().(type) {
	case *metricspb.Metric_Gauge:
		sc.numbers(sc.name(m, otlptranslator.MetricTypeGauge, "gauge"), data.Gauge.GetDataPoints(), Gauge)
	case *metricspb.Metric_Sum:
		kind, ok := kindOf(data.Sum.GetAggregationTemporality())
		if !ok {
			sc.refuse(points, "no_temporality")
			return
		}
		name := ""
		if data.Sum.GetIsMonotonic() {
			name = sc.name(m, otlptranslator.MetricTypeMonotonicCounter, "counter")
		} else {
			name = sc.name(m, otlptranslator.MetricTypeNonMonotonicCounter, "gauge")
			if kind == Counter {
				kind = Gauge // it can go down: no resets, no start at zero
			}
		}
		sc.numbers(name, data.Sum.GetDataPoints(), kind)
	case *metricspb.Metric_Histogram:
		kind, ok := kindOf(data.Histogram.GetAggregationTemporality())
		if !ok {
			sc.refuse(points, "no_temporality")
			return
		}
		name := sc.name(m, otlptranslator.MetricTypeHistogram, "histogram")
		for _, p := range data.Histogram.GetDataPoints() {
			sc.histogram(name, p, kind)
		}
	case *metricspb.Metric_Summary:
		name := sc.name(m, otlptranslator.MetricTypeSummary, "summary")
		for _, p := range data.Summary.GetDataPoints() {
			sc.summary(name, p)
		}
	case *metricspb.Metric_ExponentialHistogram:
		// They need native histograms, a second sample format in the store. No
		// SDK sends them unless asked to.
		sc.refuse(points, "exponential_histogram_not_supported")
	}
}

func (sc *scope) refuse(points int, reason string) {
	sc.rep.Points += points
	for range points {
		sc.rep.refuse(reason)
	}
}

func kindOf(t metricspb.AggregationTemporality) (Kind, bool) {
	switch t {
	case metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE:
		return Counter, true
	case metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA:
		return Delta, true
	default:
		return 0, false
	}
}

func (sc *scope) name(m *metricspb.Metric, t otlptranslator.MetricType, typeName string) string {
	// write already refused the names that cannot be converted.
	unit := model.Cut(m.GetUnit(), model.MaxName)
	name, _ := sc.w.metric.Build(otlptranslator.Metric{Name: m.GetName(), Unit: unit, Type: t})
	if _, ok := sc.w.meta[name]; !ok && len(sc.w.meta) < maxNames {
		sc.w.meta[name] = Metadata{Type: typeName, Help: strings.Clone(model.Cut(m.GetDescription(), maxHelp)), Unit: strings.Clone(unit)}
	}
	return name
}

func millis(ns uint64) int64 { return int64(ns / 1e6) }

// when returns the time of a point. Some senders leave it out.
func (sc *scope) when(ns uint64) int64 {
	if ns == 0 {
		return sc.w.store.now().UnixMilli()
	}
	return millis(ns)
}

func noValue(flags uint32) bool {
	return flags&uint32(metricspb.DataPointFlags_DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK) != 0
}

var staleNaN = math.Float64frombits(value.StaleNaN)

func (sc *scope) numbers(name string, points []*metricspb.NumberDataPoint, kind Kind) {
	for _, p := range points {
		s := Sample{T: sc.when(p.GetTimeUnixNano()), Kind: kind, Start: millis(p.GetStartTimeUnixNano()), Previous: sc.previous}
		switch v := p.GetValue().(type) {
		case *metricspb.NumberDataPoint_AsInt:
			s.V = float64(v.AsInt)
		case *metricspb.NumberDataPoint_AsDouble:
			s.V = v.AsDouble
		}
		if noValue(p.GetFlags()) {
			s.V, s.Kind = staleNaN, Gauge
		}
		attrs, whole := sc.w.attributes(p.GetAttributes())
		if !whole {
			sc.refuse(1, reasonLabels)
			continue
		}
		s.Labels = sc.labels(name, attrs, "", "")
		for _, e := range p.GetExemplars() {
			s.Exemplar = newer(s.Exemplar, e)
		}
		sc.w.point = append(sc.w.point[:0], s)
		sc.add(sc.w.point)
	}
}

func (sc *scope) histogram(name string, p *metricspb.HistogramDataPoint, kind Kind) {
	bounds, counts := p.GetExplicitBounds(), p.GetBucketCounts()
	if len(counts) != 0 && len(counts) != len(bounds)+1 || !slices.IsSorted(bounds) {
		sc.refuse(1, "malformed_histogram")
		return
	}
	attrs, whole := sc.w.attributes(p.GetAttributes())
	if !whole {
		sc.refuse(1, reasonLabels)
		return
	}
	// The store counts and refuses a point with more buckets than a metric may
	// have series. One too many is enough for that.
	bounds = bounds[:min(len(bounds), sc.w.store.lim.MaxSeriesPerMetric)]
	base := Sample{T: sc.when(p.GetTimeUnixNano()), Kind: kind, Start: millis(p.GetStartTimeUnixNano()), Previous: sc.previous}
	stale := noValue(p.GetFlags())
	if stale {
		base.Kind = Gauge
	}
	point := sc.w.point[:0]
	put := func(name, le string, v float64, e *Exemplar) {
		s := base
		s.V, s.Exemplar = v, e
		if stale {
			s.V = staleNaN
		}
		if le == "" {
			s.Labels = sc.labels(name, attrs, "", "")
		} else {
			s.Labels = sc.labels(name, attrs, labels.BucketLabel, le)
		}
		point = append(point, s)
	}
	examples := make([]*Exemplar, len(bounds)+1)
	for _, e := range p.GetExemplars() {
		i := sort.SearchFloat64s(bounds, exemplarValue(e))
		examples[i] = newer(examples[i], e)
	}
	total := uint64(0)
	for i, bound := range bounds {
		if i < len(counts) {
			total += counts[i]
		}
		put(name+"_bucket", strconv.FormatFloat(bound, 'f', -1, 64), float64(total), examples[i])
	}
	put(name+"_bucket", "+Inf", float64(p.GetCount()), examples[len(bounds)])
	put(name+"_count", "", float64(p.GetCount()), nil)
	if p.Sum != nil {
		put(name+"_sum", "", p.GetSum(), nil)
	}
	sc.w.point = point
	sc.add(point)
}

func (sc *scope) summary(name string, p *metricspb.SummaryDataPoint) {
	attrs, whole := sc.w.attributes(p.GetAttributes())
	if !whole {
		sc.refuse(1, reasonLabels)
		return
	}
	quantiles := p.GetQuantileValues()
	quantiles = quantiles[:min(len(quantiles), sc.w.store.lim.MaxSeriesPerMetric+1)] // as in histogram
	base := Sample{T: sc.when(p.GetTimeUnixNano()), Kind: Counter, Start: millis(p.GetStartTimeUnixNano()), Previous: sc.previous}
	count, sum := base, base
	count.Labels, count.V = sc.labels(name+"_count", attrs, "", ""), float64(p.GetCount())
	sum.Labels, sum.V = sc.labels(name+"_sum", attrs, "", ""), p.GetSum()
	point := append(sc.w.point[:0], count, sum)
	for _, q := range quantiles {
		point = append(point, Sample{T: base.T, V: q.GetValue(),
			Labels: sc.labels(name, attrs, "quantile", strconv.FormatFloat(q.GetQuantile(), 'f', -1, 64))})
	}
	sc.w.point = point
	sc.add(point)
}

func exemplarValue(e *metricspb.Exemplar) float64 {
	if i, ok := e.GetValue().(*metricspb.Exemplar_AsInt); ok {
		return float64(i.AsInt)
	}
	return e.GetAsDouble()
}

// newer returns the later of two exemplars. One without a trace, or with a value
// that JSON cannot write, is never later.
func newer(best *Exemplar, e *metricspb.Exemplar) *Exemplar {
	v, at := exemplarValue(e), millis(e.GetTimeUnixNano())
	if len(e.GetTraceId()) != 16 || len(e.GetSpanId()) != 8 || math.IsNaN(v) || math.IsInf(v, 0) || best != nil && best.T >= at {
		return best
	}
	return &Exemplar{TraceID: trace.TraceID(e.GetTraceId()), SpanID: trace.SpanID(e.GetSpanId()), T: at, Value: v}
}

// Metadata returns type, description and unit of the metrics seen so far.
func (w *Writer) Metadata() map[string]Metadata {
	w.mu.Lock()
	defer w.mu.Unlock()
	return maps.Clone(w.meta)
}
