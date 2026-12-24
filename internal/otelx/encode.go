package otelx

import (
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/instrumentation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/encoding/protowire"
)

// The messages of OTLP written field by field. The official exporters bring
// gRPC, its gateway and the reflection of protobuf into a binary that every
// browser downloads: 25 MB of WebAssembly for what fits in this file. The tests
// compare the result with what the official exporters send.

type enc []byte

func (b *enc) tag(field protowire.Number, t protowire.Type) {
	*b = protowire.AppendTag(*b, field, t)
}

// message writes a nested message. Most are shorter than 128 bytes, so it
// reserves one byte for the length and only moves the longer ones.
func (b *enc) message(field protowire.Number, body func()) {
	b.tag(field, protowire.BytesType)
	at := len(*b)
	*b = append(*b, 0)
	body()
	size := len(*b) - at - 1
	if extra := protowire.SizeVarint(uint64(size)) - 1; extra > 0 {
		*b = append(*b, make([]byte, extra)...)
		copy((*b)[at+1+extra:], (*b)[at+1:at+1+size])
	}
	protowire.AppendVarint((*b)[:at], uint64(size))
}

// Like every protobuf encoder, the functions below leave out zero values.

func (b *enc) str(field protowire.Number, s string) {
	if s != "" {
		b.tag(field, protowire.BytesType)
		*b = protowire.AppendString(*b, strings.ToValidUTF8(s, "\uFFFD"))
	}
}

func (b *enc) bytes(field protowire.Number, v []byte) {
	if len(v) > 0 {
		b.tag(field, protowire.BytesType)
		*b = protowire.AppendBytes(*b, v)
	}
}

func (b *enc) uint(field protowire.Number, v uint64) {
	if v != 0 {
		b.tag(field, protowire.VarintType)
		*b = protowire.AppendVarint(*b, v)
	}
}

func (b *enc) fixed64(field protowire.Number, v uint64) {
	if v != 0 {
		b.tag(field, protowire.Fixed64Type)
		*b = protowire.AppendFixed64(*b, v)
	}
}

func (b *enc) fixed32(field protowire.Number, v uint32) {
	if v != 0 {
		b.tag(field, protowire.Fixed32Type)
		*b = protowire.AppendFixed32(*b, v)
	}
}

func (b *enc) time(field protowire.Number, t time.Time) {
	b.fixed64(field, uint64(max(0, t.UnixNano())))
}

// double writes zero too: its fields are optional or one of several, where
// zero and absent differ.
func (b *enc) double(field protowire.Number, v float64) {
	b.tag(field, protowire.Fixed64Type)
	*b = protowire.AppendFixed64(*b, math.Float64bits(v))
}

func (b *enc) attribute(field protowire.Number, kv attribute.KeyValue) {
	b.message(field, func() {
		b.str(1, string(kv.Key))
		b.message(2, func() { b.value(kv.Value) })
	})
}

func (b *enc) attributes(field protowire.Number, list []attribute.KeyValue) {
	for _, kv := range list {
		b.attribute(field, kv)
	}
}

func (b *enc) set(field protowire.Number, s attribute.Set) {
	for it := s.Iter(); it.Next(); {
		b.attribute(field, it.Attribute())
	}
}

// value writes the fields of AnyValue.
func (b *enc) value(v attribute.Value) {
	switch v.Type() {
	case attribute.EMPTY:
	case attribute.BOOL:
		b.tag(2, protowire.VarintType)
		*b = protowire.AppendVarint(*b, protowire.EncodeBool(v.AsBool()))
	case attribute.INT64:
		b.tag(3, protowire.VarintType)
		*b = protowire.AppendVarint(*b, uint64(v.AsInt64()))
	case attribute.FLOAT64:
		b.double(4, v.AsFloat64())
	case attribute.BYTESLICE:
		b.tag(7, protowire.BytesType)
		*b = protowire.AppendBytes(*b, v.AsByteSlice())
	case attribute.BOOLSLICE:
		array(b, v.AsBoolSlice(), attribute.BoolValue)
	case attribute.INT64SLICE:
		array(b, v.AsInt64Slice(), attribute.Int64Value)
	case attribute.FLOAT64SLICE:
		array(b, v.AsFloat64Slice(), attribute.Float64Value)
	case attribute.STRINGSLICE:
		array(b, v.AsStringSlice(), attribute.StringValue)
	case attribute.SLICE:
		array(b, v.AsSlice(), func(v attribute.Value) attribute.Value { return v })
	case attribute.MAP:
		b.message(6, func() { b.attributes(1, v.AsMap()) })
	default:
		s, field := v.AsString(), protowire.Number(1)
		if !utf8.ValidString(s) {
			field = 7 // bytes, so that nothing is lost
		}
		b.tag(field, protowire.BytesType)
		*b = protowire.AppendString(*b, s)
	}
}

func array[T any](b *enc, list []T, wrap func(T) attribute.Value) {
	b.message(5, func() {
		for _, v := range list {
			b.message(1, func() { b.value(wrap(v)) })
		}
	})
}

// perScope writes ResourceSpans, ResourceMetrics or ResourceLogs, which have
// the same shape: the resource, then the items grouped by who recorded them.
// A process has one resource.
func (b *enc) perScope(res *resource.Resource, scopes []instrumentation.Scope, items func(scope int)) {
	b.message(1, func() {
		b.message(1, func() { b.set(1, *res.Set()) })
		for i, s := range scopes {
			b.message(2, func() {
				b.message(1, func() {
					b.str(1, s.Name)
					b.str(2, s.Version)
					b.set(3, s.Attributes)
				})
				items(i)
				b.str(3, s.SchemaURL)
			})
		}
		b.str(3, res.SchemaURL())
	})
}

// group sorts n items by scope: the scopes in order of appearance, and the
// index of the scope of each item.
func group(n int, scope func(int) instrumentation.Scope) (scopes []instrumentation.Scope, of []int) {
	of = make([]int, n)
	seen := map[instrumentation.Scope]int{}
	for i := range n {
		s := scope(i)
		at, ok := seen[s]
		if !ok {
			at = len(scopes)
			seen[s] = at
			scopes = append(scopes, s)
		}
		of[i] = at
	}
	return scopes, of
}

func (b *enc) spans(list []sdktrace.ReadOnlySpan) {
	scopes, of := group(len(list), func(i int) instrumentation.Scope { return list[i].InstrumentationScope() })
	b.perScope(list[0].Resource(), scopes, func(scope int) {
		for i, s := range list {
			if of[i] == scope {
				b.message(2, func() { b.span(s) })
			}
		}
	})
}

func (b *enc) span(s sdktrace.ReadOnlySpan) {
	sc, parent := s.SpanContext(), s.Parent()
	b.ids(1, 2, sc)
	b.str(3, sc.TraceState().String())
	if id := parent.SpanID(); id.IsValid() {
		b.bytes(4, id[:])
	}
	b.str(5, s.Name())
	b.uint(6, uint64(s.SpanKind())) // the numbers are the same in both
	b.time(7, s.StartTime())
	b.time(8, s.EndTime())
	b.attributes(9, s.Attributes())
	b.uint(10, uint64(s.DroppedAttributes()))
	for _, e := range s.Events() {
		b.message(11, func() {
			b.time(1, e.Time)
			b.str(2, e.Name)
			b.attributes(3, e.Attributes)
			b.uint(4, uint64(e.DroppedAttributeCount))
		})
	}
	b.uint(12, uint64(s.DroppedEvents()))
	for _, l := range s.Links() {
		b.message(13, func() {
			b.ids(1, 2, l.SpanContext)
			b.str(3, l.SpanContext.TraceState().String())
			b.attributes(4, l.Attributes)
			b.uint(5, uint64(l.DroppedAttributeCount))
			b.fixed32(6, flags(l.SpanContext, l.SpanContext))
		})
	}
	b.uint(14, uint64(s.DroppedLinks()))
	b.message(15, func() {
		b.str(2, s.Status().Description)
		switch s.Status().Code {
		case codes.Ok:
			b.uint(3, 1)
		case codes.Error:
			b.uint(3, 2)
		}
	})
	b.fixed32(16, flags(sc, parent))
}

func (b *enc) ids(traceField, spanField protowire.Number, sc trace.SpanContext) {
	t, s := sc.TraceID(), sc.SpanID()
	b.bytes(traceField, t[:])
	b.bytes(spanField, s[:])
}

// flags says, besides the W3C flags, whether the parent is in another process.
func flags(sc, parent trace.SpanContext) uint32 {
	const known, remote = 1 << 8, 1 << 9
	f := uint32(sc.TraceFlags()) | known
	if parent.IsRemote() {
		f |= remote
	}
	return f
}

func (b *enc) logs(list []sdklog.Record) {
	scopes, of := group(len(list), func(i int) instrumentation.Scope { return list[i].InstrumentationScope() })
	b.perScope(list[0].Resource(), scopes, func(scope int) {
		for i := range list {
			if of[i] == scope {
				b.message(2, func() { b.log(&list[i]) })
			}
		}
	})
}

func (b *enc) log(r *sdklog.Record) {
	b.time(1, r.Timestamp())
	b.uint(2, uint64(max(0, r.Severity()))) // the numbers are the same in both
	b.str(3, r.SeverityText())
	b.message(5, func() { b.value(r.Body()) })
	r.WalkAttributes(func(kv attribute.KeyValue) bool { b.attribute(6, kv); return true })
	b.uint(7, uint64(r.DroppedAttributes()))
	b.fixed32(8, uint32(r.TraceFlags()))
	if id := r.TraceID(); id.IsValid() {
		b.bytes(9, id[:])
	}
	if id := r.SpanID(); id.IsValid() {
		b.bytes(10, id[:])
	}
	b.time(11, r.ObservedTimestamp())
	b.str(12, r.EventName())
}

func (b *enc) metrics(rm *metricdata.ResourceMetrics) {
	scopes := make([]instrumentation.Scope, len(rm.ScopeMetrics))
	for i, sm := range rm.ScopeMetrics {
		scopes[i] = sm.Scope
	}
	b.perScope(rm.Resource, scopes, func(scope int) {
		for _, m := range rm.ScopeMetrics[scope].Metrics {
			b.message(2, func() {
				b.str(1, m.Name)
				b.str(2, m.Description)
				b.str(3, m.Unit)
				b.data(m.Data)
			})
		}
	})
}

// data leaves out exponential histograms and summaries: the SDK only makes them
// when asked to, and nothing here asks.
func (b *enc) data(a metricdata.Aggregation) {
	switch a := a.(type) {
	case metricdata.Gauge[int64]:
		b.message(5, func() { numbers(b, a.DataPoints) })
	case metricdata.Gauge[float64]:
		b.message(5, func() { numbers(b, a.DataPoints) })
	case metricdata.Sum[int64]:
		sum(b, a)
	case metricdata.Sum[float64]:
		sum(b, a)
	case metricdata.Histogram[int64]:
		histogram(b, a)
	case metricdata.Histogram[float64]:
		histogram(b, a)
	}
}

func (b *enc) temporality(t metricdata.Temporality) {
	switch t {
	case metricdata.DeltaTemporality:
		b.uint(2, 1)
	case metricdata.CumulativeTemporality:
		b.uint(2, 2)
	}
}

func sum[N int64 | float64](b *enc, s metricdata.Sum[N]) {
	b.message(7, func() {
		numbers(b, s.DataPoints)
		b.temporality(s.Temporality)
		b.uint(3, protowire.EncodeBool(s.IsMonotonic))
	})
}

func numbers[N int64 | float64](b *enc, points []metricdata.DataPoint[N]) {
	for _, p := range points {
		b.message(1, func() {
			b.time(2, p.StartTime)
			b.time(3, p.Time)
			number(b, 4, p.Value)
			exemplars(b, 5, p.Exemplars)
			b.set(7, p.Attributes)
		})
	}
}

// number writes a float in the field given. Integers are in field 6 of both
// messages that have numbers.
func number[N int64 | float64](b *enc, float protowire.Number, v N) {
	switch v := any(v).(type) {
	case float64:
		b.double(float, v)
	case int64:
		b.tag(6, protowire.Fixed64Type)
		*b = protowire.AppendFixed64(*b, uint64(v))
	}
}

func histogram[N int64 | float64](b *enc, h metricdata.Histogram[N]) {
	b.message(9, func() {
		for _, p := range h.DataPoints {
			b.message(1, func() {
				b.time(2, p.StartTime)
				b.time(3, p.Time)
				b.fixed64(4, p.Count)
				if sum := float64(p.Sum); !math.IsNaN(sum) { // NaN: nobody knows the sum
					b.double(5, sum)
				}
				b.packed(6, len(p.BucketCounts), func(i int) uint64 { return p.BucketCounts[i] })
				b.packed(7, len(p.Bounds), func(i int) uint64 { return math.Float64bits(p.Bounds[i]) })
				exemplars(b, 8, p.Exemplars)
				b.set(9, p.Attributes)
				if v, ok := p.Min.Value(); ok {
					b.double(11, float64(v))
				}
				if v, ok := p.Max.Value(); ok {
					b.double(12, float64(v))
				}
			})
		}
		b.temporality(h.Temporality)
	})
}

func (b *enc) packed(field protowire.Number, n int, at func(int) uint64) {
	if n == 0 {
		return
	}
	b.tag(field, protowire.BytesType)
	*b = protowire.AppendVarint(*b, uint64(8*n))
	for i := range n {
		*b = protowire.AppendFixed64(*b, at(i))
	}
}

func exemplars[N int64 | float64](b *enc, field protowire.Number, list []metricdata.Exemplar[N]) {
	for _, e := range list {
		b.message(field, func() {
			b.time(2, e.Time)
			number(b, 3, e.Value)
			b.bytes(4, e.SpanID)
			b.bytes(5, e.TraceID)
			b.attributes(7, e.FilteredAttributes)
		})
	}
}
