package model

import (
	"encoding/json"
	"math"
	"strings"
	"testing"

	commonpb "go.opentelemetry.io/proto/slim/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/slim/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/slim/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/slim/otlp/trace/v1"
)

func text(s string) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: s}}
}

func number(f float64) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: f}}
}

func resource(kv ...string) *resourcepb.Resource {
	r := &resourcepb.Resource{}
	for i := 0; i < len(kv); i += 2 {
		r.Attributes = append(r.Attributes, &commonpb.KeyValue{Key: kv[i], Value: text(kv[i+1])})
	}
	return r
}

func TestSpansThatAreNotValid(t *testing.T) {
	id, sid := make([]byte, 16), make([]byte, 8)
	id[0], sid[0] = 1, 1
	in := []*tracepb.ResourceSpans{{ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{
		{TraceId: id, SpanId: sid, Name: "good", StartTimeUnixNano: 10, EndTimeUnixNano: 5}, // the clock went back
		{TraceId: make([]byte, 16), SpanId: sid, Name: "zero trace"},
		{TraceId: id[:4], SpanId: sid, Name: "short trace"},
		{TraceId: id, Name: "no span id"},
	}}}}}
	var d Decoder
	out, invalid := d.Spans(in)
	if len(out) != 1 || invalid != 3 || out[0].Name != "good" || out[0].Duration != 0 || out[0].Service != "unknown_service" {
		t.Fatalf("%d invalid, %+v", invalid, out)
	}
}

func TestValuesSurviveJSON(t *testing.T) {
	list := &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{ArrayValue: &commonpb.ArrayValue{Values: []*commonpb.AnyValue{number(math.NaN()), number(1.5), {}}}}}
	nested := &commonpb.AnyValue{Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{Values: []*commonpb.KeyValue{{Key: "z", Value: number(math.Inf(-1))}, {Key: "a", Value: list}}}}}
	var d Decoder
	a := d.attrs([]*commonpb.KeyValue{{Key: "nested", Value: nested}, {Key: "bytes", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BytesValue{BytesValue: []byte{1, 2}}}},
		{Key: "long", Value: text(strings.Repeat("é", maxValue))}})
	b, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(b), `{"nested":{"z":"-Inf","a":["NaN",1.5,null]},"bytes":"AQI=","long":"é`) {
		t.Errorf("%.200s", b)
	}
	if n := len(a.String("long")); n > maxValue+16 {
		t.Errorf("a value of %d bytes was kept", n)
	}
	if strings.Contains(string(b), `\ufffd`) || strings.ContainsRune(string(b), '\uFFFD') {
		t.Error("the cut went through the middle of a character")
	}
}

// Size does not count names, so none may be long, and a cut one must not keep
// the message it came in alive.
func TestLongNamesAreCut(t *testing.T) {
	long := strings.Repeat("é", 1<<19)
	res, scope := resource("service.name", long, "service.instance.id", long), &commonpb.InstrumentationScope{Name: long}
	list := []*commonpb.KeyValue{{Key: long, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BytesValue{BytesValue: []byte(long)}}}}
	id := make([]byte, 16)
	id[0] = 1
	var d Decoder
	spans, _ := d.Spans([]*tracepb.ResourceSpans{{Resource: res, ScopeSpans: []*tracepb.ScopeSpans{{Scope: scope, Spans: []*tracepb.Span{{TraceId: id, SpanId: id[:8], Attributes: list}}}}}})
	records := d.Logs([]*logspb.ResourceLogs{{Resource: res, ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{{SeverityText: long, Attributes: list}}}}}}, 0)
	s, l := spans[0], records[0]
	for name, text := range map[string]string{"service": s.Service, "instance": s.Instance, "scope": s.Scope, "key": s.Attributes[0].Key,
		"service of a log": l.Service, "instance of a log": l.Instance, "severity": l.Severity, "key of a log": l.Attributes[0].Key} {
		if len(text) > MaxName+16 || !strings.HasSuffix(text, "é...[cut]") {
			t.Errorf("%s: %d bytes, ends in %q", name, len(text), text[max(0, len(text)-12):])
		}
	}
	if b, _ := s.Attributes[0].Value.([]byte); len(b) != maxValue || cap(b) > 2*maxValue {
		t.Errorf("kept %d bytes in a slice of %d", len(b), cap(b))
	}
	if peer := (Attrs{{"server.address", long[:1_000]}}).String("server.address"); len(peer) > MaxName+16 {
		t.Errorf("a name of %d bytes on the service map", len(peer))
	}
}

func TestLogs(t *testing.T) {
	var d Decoder
	out := d.Logs([]*logspb.ResourceLogs{{Resource: resource("service.name", "ledger", "service.namespace", "shop"), ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{
		{TimeUnixNano: 5, ObservedTimeUnixNano: 9, SeverityNumber: 18, SeverityText: "oops", Body: text("a")},
		{ObservedTimeUnixNano: 9, SeverityText: "warn", Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 7}}},
		{Body: nil},
	}}}}}, 100)
	if len(out) != 3 {
		t.Fatalf("%d records", len(out))
	}
	if out[0].Time != 5 || out[1].Time != 9 || out[2].Time != 100 {
		t.Errorf("times %d %d %d", out[0].Time, out[1].Time, out[2].Time)
	}
	if out[0].SeverityNumber != 18 || out[1].SeverityNumber != 13 || out[1].Body != int64(7) || out[2].Severity != "UNSPECIFIED" || out[0].Service != "ledger" {
		t.Errorf("%+v %+v", out[0], out[1])
	}
}

func TestSeverity(t *testing.T) {
	for n, want := range map[int32]string{0: "UNSPECIFIED", 1: "TRACE", 9: "INFO", 12: "INFO", 13: "WARN", 24: "FATAL"} {
		if got := SeverityName(n); got != want {
			t.Errorf("%d is %s, want %s", n, got, want)
		}
	}
	if n, ok := SeverityNumber("Error"); n != 17 || !ok {
		t.Error(n, ok)
	}
	if _, ok := SeverityNumber("loud"); ok {
		t.Error("loud is not a severity")
	}
}
