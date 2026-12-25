package model

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	"go.opentelemetry.io/otel/trace"
	commonpb "go.opentelemetry.io/proto/slim/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/slim/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/slim/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/slim/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/slim/otlp/trace/v1"
)

const (
	// maxValue is where a text value is cut. Longer ones are payloads, not telemetry.
	maxValue = 16 << 10
	// maxName is where names are cut: of services, scopes, attributes.
	maxName = 256
	// Strings up to maxShared are kept once, however many spans repeat them.
	maxShared      = 256
	sharedCapacity = 8192
)

// Decoder turns OTLP messages into this package's types. It is not safe for
// concurrent use.
type Decoder struct {
	// shared avoids one copy of "http.request.method" per span.
	shared map[string]string
}

func (d *Decoder) share(s string) string {
	if len(s) > maxShared {
		return s
	}
	if v, ok := d.shared[s]; ok {
		return v
	}
	if d.shared == nil || len(d.shared) >= sharedCapacity {
		// Starting over costs some duplicates and keeps the table bounded.
		d.shared = make(map[string]string, 256)
	}
	d.shared[s] = s
	return s
}

// Cut shortens a text to about limit bytes and shows that it did.
func Cut(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	for limit > 0 && !utf8.RuneStart(s[limit]) {
		limit--
	}
	return s[:limit] + "...[cut]" // a copy: the short text must not hold the long one
}

func (d *Decoder) text(s string) string { return d.share(Cut(s, maxValue)) }
func (d *Decoder) name(s string) string { return d.share(Cut(s, maxName)) }

func (d *Decoder) attrs(kvs []*commonpb.KeyValue) Attrs {
	if len(kvs) == 0 {
		return nil
	}
	out := make(Attrs, 0, len(kvs))
	for _, kv := range kvs {
		out = append(out, Attr{Key: d.name(kv.GetKey()), Value: d.value(kv.GetValue())})
	}
	return out
}

func (d *Decoder) value(v *commonpb.AnyValue) any {
	switch v := v.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return d.text(v.StringValue)
	case *commonpb.AnyValue_BoolValue:
		return v.BoolValue
	case *commonpb.AnyValue_IntValue:
		return v.IntValue
	case *commonpb.AnyValue_DoubleValue:
		if f := v.DoubleValue; math.IsNaN(f) || math.IsInf(f, 0) {
			// JSON has no such numbers, and one would make the trace unreadable.
			return strconv.FormatFloat(f, 'g', -1, 64)
		}
		return v.DoubleValue
	case *commonpb.AnyValue_BytesValue:
		if len(v.BytesValue) > maxValue {
			return bytes.Clone(v.BytesValue[:maxValue])
		}
		return v.BytesValue
	case *commonpb.AnyValue_ArrayValue:
		out := make([]any, 0, len(v.ArrayValue.GetValues()))
		for _, e := range v.ArrayValue.GetValues() {
			out = append(out, d.value(e))
		}
		return out
	case *commonpb.AnyValue_KvlistValue:
		return d.attrs(v.KvlistValue.GetValues())
	default:
		return nil
	}
}

// Source identifies who sent a batch.
type Source struct{ Service, Instance string }

// Source reads the identity from the resource. The semantic conventions
// require a service name and give this one to who has none.
func (d *Decoder) Source(r *resourcepb.Resource) Source {
	src := Source{Service: "unknown_service"}
	for _, kv := range r.GetAttributes() {
		switch v := kv.GetValue().GetStringValue(); {
		case v == "":
		case kv.GetKey() == "service.name":
			src.Service = d.name(v)
		case kv.GetKey() == "service.instance.id":
			src.Instance = d.name(v)
		}
	}
	return src
}

var kinds = map[tracepb.Span_SpanKind]string{
	tracepb.Span_SPAN_KIND_SERVER:   KindServer,
	tracepb.Span_SPAN_KIND_CLIENT:   KindClient,
	tracepb.Span_SPAN_KIND_PRODUCER: KindProducer,
	tracepb.Span_SPAN_KIND_CONSUMER: KindConsumer,
}

// Spans decodes a request. The second result counts spans refused because
// their identifiers are invalid.
func (d *Decoder) Spans(in []*tracepb.ResourceSpans) (out []*Span, invalid int) {
	for _, rs := range in {
		src := d.Source(rs.GetResource())
		for _, ss := range rs.GetScopeSpans() {
			scope := d.name(ss.GetScope().GetName())
			for _, s := range ss.GetSpans() {
				span := d.span(s)
				if span == nil {
					invalid++
					continue
				}
				span.Service, span.Instance, span.Scope = src.Service, src.Instance, scope
				out = append(out, span)
			}
		}
	}
	return out, invalid
}

func (d *Decoder) span(s *tracepb.Span) *Span {
	out := &Span{
		Name: d.text(s.GetName()), Kind: KindInternal,
		Start:      Millis(s.GetStartTimeUnixNano()),
		Error:      s.GetStatus().GetCode() == tracepb.Status_STATUS_CODE_ERROR,
		Attributes: d.attrs(s.GetAttributes()),
	}
	if copy(out.TraceID[:], s.GetTraceId()) != 16 || len(s.GetTraceId()) != 16 || !out.TraceID.IsValid() ||
		copy(out.SpanID[:], s.GetSpanId()) != 8 || len(s.GetSpanId()) != 8 || !out.SpanID.IsValid() {
		return nil
	}
	if len(s.GetParentSpanId()) == 8 {
		copy(out.ParentID[:], s.GetParentSpanId())
	}
	if k, ok := kinds[s.GetKind()]; ok {
		out.Kind = k
	}
	if s.GetEndTimeUnixNano() > s.GetStartTimeUnixNano() {
		out.Duration = Millis(s.GetEndTimeUnixNano() - s.GetStartTimeUnixNano())
	}
	if out.Error {
		out.StatusMessage = d.text(s.GetStatus().GetMessage())
	}
	for _, e := range s.GetEvents() {
		out.Events = append(out.Events, Event{Name: d.text(e.GetName()), Time: Millis(e.GetTimeUnixNano()), Attributes: d.attrs(e.GetAttributes())})
	}
	for _, l := range s.GetLinks() {
		link := Link{Attributes: d.attrs(l.GetAttributes())}
		copy(link.TraceID[:], l.GetTraceId())
		copy(link.SpanID[:], l.GetSpanId())
		out.Links = append(out.Links, link)
	}
	return out
}

// Logs decodes a request. received fills in for records without a time.
func (d *Decoder) Logs(in []*logspb.ResourceLogs, received Millis) []*Log {
	var out []*Log
	for _, rl := range in {
		src := d.Source(rl.GetResource())
		for _, sl := range rl.GetScopeLogs() {
			for _, r := range sl.GetLogRecords() {
				l := &Log{
					Time: Millis(r.GetTimeUnixNano()), Service: src.Service, Instance: src.Instance,
					Severity: d.name(r.GetSeverityText()), SeverityNumber: int32(r.GetSeverityNumber()),
					Body: d.value(r.GetBody()), Attributes: d.attrs(r.GetAttributes()),
				}
				if l.Time == 0 {
					l.Time = Millis(r.GetObservedTimeUnixNano())
				}
				if l.Time == 0 {
					l.Time = received
				}
				if l.Severity == "" {
					l.Severity = SeverityName(l.SeverityNumber)
				} else if l.SeverityNumber == 0 {
					l.SeverityNumber, _ = SeverityNumber(l.Severity)
				}
				if len(r.GetTraceId()) == 16 {
					copy(l.TraceID[:], r.GetTraceId())
				}
				if len(r.GetSpanId()) == 8 {
					copy(l.SpanID[:], r.GetSpanId())
				}
				out = append(out, l)
			}
		}
	}
	return out
}

// The first number of each severity range in the OpenTelemetry log model.
var severities = []struct {
	name  string
	first int32
}{{"TRACE", 1}, {"DEBUG", 5}, {"INFO", 9}, {"WARN", 13}, {"ERROR", 17}, {"FATAL", 21}}

// SeverityName returns the short name of a severity number.
func SeverityName(n int32) string {
	name := "UNSPECIFIED"
	for _, s := range severities {
		if n >= s.first {
			name = s.name
		}
	}
	return name
}

// SeverityNumber returns the lowest number of a named severity.
func SeverityNumber(name string) (int32, bool) {
	for _, s := range severities {
		if strings.EqualFold(name, s.name) {
			return s.first, true
		}
	}
	return 0, false
}

// Text writes an attribute value the way a metric label shows it: text as it
// is, anything structured as JSON.
func Text(v *commonpb.AnyValue) string {
	switch v := v.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return v.StringValue
	case *commonpb.AnyValue_BoolValue:
		return strconv.FormatBool(v.BoolValue)
	case *commonpb.AnyValue_IntValue:
		return strconv.FormatInt(v.IntValue, 10)
	case *commonpb.AnyValue_DoubleValue:
		return strconv.FormatFloat(v.DoubleValue, 'f', -1, 64)
	case *commonpb.AnyValue_BytesValue:
		return base64.StdEncoding.EncodeToString(v.BytesValue)
	case nil:
		return ""
	default:
		var d Decoder
		b, err := json.Marshal(d.value(&commonpb.AnyValue{Value: v}))
		if err != nil {
			return ""
		}
		return string(b)
	}
}

// OTLP/JSON writes identifiers in hexadecimal, but the generic protobuf JSON
// reader takes them for base64. Both identifiers have a length that survives
// the round trip, so encoding the wrong bytes again gives back the text.
func fixID(id *[]byte) {
	if len(*id) == 0 {
		return
	}
	raw, err := hex.DecodeString(base64.StdEncoding.EncodeToString(*id))
	if err != nil {
		raw = []byte{0} // wrong length: refused later as invalid
	}
	*id = raw
}

// FixSpanIDs repairs identifiers read from OTLP/JSON.
func FixSpanIDs(in []*tracepb.ResourceSpans) {
	for _, rs := range in {
		for _, ss := range rs.GetScopeSpans() {
			for _, s := range ss.GetSpans() {
				fixID(&s.TraceId)
				fixID(&s.SpanId)
				fixID(&s.ParentSpanId)
				for _, l := range s.GetLinks() {
					fixID(&l.TraceId)
					fixID(&l.SpanId)
				}
			}
		}
	}
}

// FixLogIDs repairs identifiers read from OTLP/JSON.
func FixLogIDs(in []*logspb.ResourceLogs) {
	for _, rl := range in {
		for _, sl := range rl.GetScopeLogs() {
			for _, r := range sl.GetLogRecords() {
				fixID(&r.TraceId)
				fixID(&r.SpanId)
			}
		}
	}
}

// FixMetricIDs repairs the identifiers of exemplars read from OTLP/JSON.
func FixMetricIDs(in []*metricspb.ResourceMetrics) {
	fix := func(list []*metricspb.Exemplar) {
		for _, e := range list {
			fixID(&e.TraceId)
			fixID(&e.SpanId)
		}
	}
	for _, rm := range in {
		for _, sm := range rm.GetScopeMetrics() {
			for _, m := range sm.GetMetrics() {
				for _, p := range m.GetGauge().GetDataPoints() {
					fix(p.GetExemplars())
				}
				for _, p := range m.GetSum().GetDataPoints() {
					fix(p.GetExemplars())
				}
				for _, p := range m.GetHistogram().GetDataPoints() {
					fix(p.GetExemplars())
				}
			}
		}
	}
}

// TraceID parses the hexadecimal form. A traceparent style short id is not
// accepted: the caller asked for something that cannot exist.
func TraceID(s string) (trace.TraceID, error) { return trace.TraceIDFromHex(strings.ToLower(s)) }
