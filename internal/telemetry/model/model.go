// Package model holds the spans and log records the telemetry service keeps,
// already decoded from OTLP and small enough to stay in memory.
package model

import (
	"bytes"
	"encoding/json"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/trace"
)

// Millis is a time or a duration in nanoseconds. JSON shows it in
// milliseconds with the fraction, which JavaScript reads without loss at the
// precision a screen needs.
type Millis int64

// MarshalJSON implements json.Marshaler.
func (m Millis) MarshalJSON() ([]byte, error) {
	return strconv.AppendFloat(nil, float64(m)/1e6, 'f', -1, 64), nil
}

// Time returns the instant m represents.
func (m Millis) Time() time.Time { return time.Unix(0, int64(m)) }

// Duration returns the length m represents.
func (m Millis) Duration() time.Duration { return time.Duration(m) }

// Attr is one attribute. Value is a string, bool, int64, float64, []byte,
// []any or Attrs.
type Attr struct {
	Key   string
	Value any
}

// Attrs keeps the order in which attributes arrived.
type Attrs []Attr

// Get returns the value of a key, or nil.
func (a Attrs) Get(key string) any {
	for i := range a {
		if a[i].Key == key {
			return a[i].Value
		}
	}
	return nil
}

// String returns the first of the keys that holds a non-empty string, cut like a
// name: what is looked up here ends in labels and on the service map.
func (a Attrs) String(keys ...string) string {
	for _, k := range keys {
		if s, ok := a.Get(k).(string); ok && s != "" {
			return Cut(s, MaxName)
		}
	}
	return ""
}

// MarshalJSON writes an object in arrival order.
func (a Attrs) MarshalJSON() ([]byte, error) {
	var b bytes.Buffer
	b.WriteByte('{')
	for i, kv := range a {
		if i > 0 {
			b.WriteByte(',')
		}
		k, err := json.Marshal(kv.Key)
		if err != nil {
			return nil, err
		}
		b.Write(k)
		b.WriteByte(':')
		val, err := json.Marshal(kv.Value)
		if err != nil {
			return nil, err
		}
		b.Write(val)
	}
	b.WriteByte('}')
	return b.Bytes(), nil
}

// Span kinds as they appear in JSON.
const (
	KindInternal = "internal"
	KindServer   = "server"
	KindClient   = "client"
	KindProducer = "producer"
	KindConsumer = "consumer"
)

// Event is something that happened during a span.
type Event struct {
	Name       string `json:"name"`
	Time       Millis `json:"time_ms"`
	Attributes Attrs  `json:"attributes,omitempty"`
}

// Link points to a related span, often in another trace.
type Link struct {
	TraceID    trace.TraceID `json:"trace_id"`
	SpanID     trace.SpanID  `json:"span_id"`
	Attributes Attrs         `json:"attributes,omitempty"`
}

// Span is one finished span. It never changes after decoding, so it can be
// shared between the store, the stream and the queries.
type Span struct {
	TraceID       trace.TraceID `json:"trace_id"`
	SpanID        trace.SpanID  `json:"span_id"`
	ParentID      trace.SpanID  `json:"parent_span_id,omitzero"`
	Service       string        `json:"service"`
	Instance      string        `json:"instance,omitempty"`
	Scope         string        `json:"scope,omitempty"`
	Name          string        `json:"name"`
	Kind          string        `json:"kind"`
	Start         Millis        `json:"start_ms"`
	Duration      Millis        `json:"duration_ms"`
	Error         bool          `json:"error"`
	StatusMessage string        `json:"status_message,omitempty"`
	Attributes    Attrs         `json:"attributes,omitempty"`
	Events        []Event       `json:"events,omitempty"`
	Links         []Link        `json:"links,omitempty"`
}

// End is the instant the span finished.
func (s *Span) End() Millis { return s.Start + s.Duration }

// Log is one log record.
type Log struct {
	Time           Millis        `json:"time_ms"`
	Service        string        `json:"service"`
	Instance       string        `json:"instance,omitempty"`
	Severity       string        `json:"severity"`
	SeverityNumber int32         `json:"severity_number"`
	Body           any           `json:"body"`
	TraceID        trace.TraceID `json:"trace_id,omitzero"`
	SpanID         trace.SpanID  `json:"span_id,omitzero"`
	Attributes     Attrs         `json:"attributes,omitempty"`
}

// Approximate cost of the Go structures, on top of the bytes of the text.
const (
	spanCost  = 320
	attrCost  = 48
	eventCost = 72
	linkCost  = 48
	logCost   = 200
)

// Size estimates the memory a span holds. It counts shared strings again, so
// the real number is lower.
func (s *Span) Size() int64 {
	n := spanCost + len(s.Name) + len(s.StatusMessage) + s.Attributes.size()
	for i := range s.Events {
		n += eventCost + len(s.Events[i].Name) + s.Events[i].Attributes.size()
	}
	for i := range s.Links {
		n += linkCost + s.Links[i].Attributes.size()
	}
	return int64(n)
}

// Size estimates the memory a log record holds.
func (l *Log) Size() int64 {
	return int64(logCost + valueSize(l.Body) + l.Attributes.size())
}

func (a Attrs) size() int {
	n := 0
	for i := range a {
		n += attrCost + len(a[i].Key) + valueSize(a[i].Value)
	}
	return n
}

func valueSize(v any) int {
	switch v := v.(type) {
	case string:
		return len(v)
	case []byte:
		return len(v)
	case []any:
		n := 0
		for _, e := range v {
			n += 16 + valueSize(e)
		}
		return n
	case Attrs:
		return v.size()
	default:
		return 8
	}
}
