package telemetry

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/model"
	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/traces"
	collectorlogs "go.opentelemetry.io/proto/slim/otlp/collector/logs/v1"
	collectormetrics "go.opentelemetry.io/proto/slim/otlp/collector/metrics/v1"
	collectortrace "go.opentelemetry.io/proto/slim/otlp/collector/trace/v1"
	"google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	maxCompressed = 4 << 20
	maxBody       = 4 << 20
	// An empty span takes two bytes in a request and 500 in memory. A batch of
	// 8192 spans with nine attributes each stays below this.
	maxDecoded = 24 << 20
	// A message takes about this much: as it came, as it stays, and its place in
	// a list or an index.
	messageCost = 72
	fieldCost   = 30
	// Larger ones than this are decoded one at a time.
	largeDecoded = maxDecoded / 8
	// How many requests are read and decoded at a time, and how long the others
	// wait before they are told to come back.
	parallelReceives = 4
	receiveWait      = 2 * time.Second
)

const (
	typeProtobuf = "application/x-protobuf"
	typeJSON     = "application/json"
)

// httpError is an answer other than 200. OTLP senders retry only 429, 502, 503
// and 504, so the code decides whether data comes again.
type httpError struct {
	code int
	text string
}

func (e *httpError) Error() string { return e.text }

func (s *Server) receiveTraces(w http.ResponseWriter, r *http.Request) {
	var in collectortrace.ExportTraceServiceRequest
	s.receive(w, r, &in, func(isJSON bool) proto.Message {
		if isJSON {
			model.FixSpanIDs(in.ResourceSpans)
		}
		var d model.Decoder
		spans, invalid := d.Spans(in.ResourceSpans)
		tooLarge := 0
		// A request may bring more traces than fit. The store makes room after each
		// part, and with one thread the garbage waits until somebody lets go of it.
		for part := range slices.Chunk(spans, 1_000) {
			// Spans of a trace that was sampled out are not an error of the sender.
			tooLarge += s.traces.Add(part)[traces.DiscardTooLarge]
			runtime.Gosched()
		}
		s.hub.spans(spans)
		out := &collectortrace.ExportTraceServiceResponse{}
		if invalid+tooLarge > 0 {
			out.PartialSuccess = &collectortrace.ExportTracePartialSuccess{RejectedSpans: int64(invalid + tooLarge),
				ErrorMessage: fmt.Sprintf("invalid identifiers: %d, trace too large: %d", invalid, tooLarge)}
		}
		return out
	})
}

func (s *Server) receiveMetrics(w http.ResponseWriter, r *http.Request) {
	var in collectormetrics.ExportMetricsServiceRequest
	s.receive(w, r, &in, func(isJSON bool) proto.Message {
		if isJSON {
			model.FixMetricIDs(in.ResourceMetrics)
		}
		rep := s.writer.Write(in.ResourceMetrics)
		s.traces.Pin(rep.Pinned)
		out := &collectormetrics.ExportMetricsServiceResponse{}
		if rep.Rejected > 0 {
			out.PartialSuccess = &collectormetrics.ExportMetricsPartialSuccess{RejectedDataPoints: int64(rep.Rejected), ErrorMessage: rep.Message()}
		}
		return out
	})
}

func (s *Server) receiveLogs(w http.ResponseWriter, r *http.Request) {
	var in collectorlogs.ExportLogsServiceRequest
	s.receive(w, r, &in, func(isJSON bool) proto.Message {
		if isJSON {
			model.FixLogIDs(in.ResourceLogs)
		}
		var d model.Decoder
		records := d.Logs(in.ResourceLogs, model.Millis(s.cfg.Now().UnixNano()))
		tooLarge := s.logs.Add(records)
		s.hub.logs(records)
		out := &collectorlogs.ExportLogsServiceResponse{}
		if tooLarge > 0 {
			out.PartialSuccess = &collectorlogs.ExportLogsPartialSuccess{RejectedLogRecords: int64(tooLarge), ErrorMessage: fmt.Sprintf("record too large: %d", tooLarge)}
		}
		return out
	})
}

// receive reads a request in either encoding, hands it to store and answers in
// the same encoding.
func (s *Server) receive(w http.ResponseWriter, r *http.Request, in proto.Message, store func(isJSON bool) proto.Message) {
	contentType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	out, err := s.decode(w, r, contentType, in, store)
	code := http.StatusOK
	if err != nil {
		var known *httpError
		if !errors.As(err, &known) {
			known = &httpError{http.StatusBadRequest, err.Error()}
		}
		code, out = known.code, &status.Status{Message: known.text}
		if code == http.StatusServiceUnavailable {
			w.Header().Set("Retry-After", "1")
		}
	}
	var body []byte
	if contentType == typeJSON {
		w.Header().Set("Content-Type", typeJSON)
		body, err = protojson.Marshal(out)
	} else {
		w.Header().Set("Content-Type", typeProtobuf)
		body, err = proto.Marshal(out)
	}
	if err != nil {
		code = http.StatusInternalServerError
	}
	w.WriteHeader(code)
	_, _ = w.Write(body)
}

var gzipReaders = sync.Pool{New: func() any { return new(gzip.Reader) }}

func (s *Server) decode(w http.ResponseWriter, r *http.Request, contentType string, in proto.Message, store func(isJSON bool) proto.Message) (proto.Message, error) {
	if contentType != typeProtobuf && contentType != typeJSON {
		return nil, &httpError{http.StatusUnsupportedMediaType, "Content-Type must be " + typeProtobuf + " or " + typeJSON}
	}
	encoding := strings.ToLower(r.Header.Get("Content-Encoding"))
	if !slices.Contains([]string{"", "identity", "gzip"}, encoding) {
		return nil, &httpError{http.StatusUnsupportedMediaType, "Content-Encoding must be gzip or absent"}
	}
	wait := time.NewTimer(receiveWait)
	defer wait.Stop()
	select {
	case s.receiving <- struct{}{}:
		defer func() { <-s.receiving }()
	case <-wait.C:
		return nil, &httpError{http.StatusServiceUnavailable, "too many requests at the same time"}
	case <-r.Context().Done():
		return nil, r.Context().Err()
	}

	var body io.Reader = http.MaxBytesReader(w, r.Body, maxCompressed)
	if encoding == "gzip" {
		z, ok := gzipReaders.Get().(*gzip.Reader)
		if !ok {
			return nil, errors.New("gzip reader pool is broken")
		}
		defer gzipReaders.Put(z)
		if err := z.Reset(body); err != nil {
			return nil, readError(err)
		}
		// A few kilobytes can expand to gigabytes.
		body = io.LimitReader(z, maxBody+1)
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return nil, readError(err)
	}
	if len(data) > maxBody {
		return nil, &httpError{http.StatusRequestEntityTooLarge, fmt.Sprintf("more than %d MiB after decompression", maxBody>>20)}
	}
	isJSON := contentType == typeJSON
	size := decodedSize(data, isJSON, in.ProtoReflect().Descriptor())
	if size > maxDecoded {
		return nil, &httpError{http.StatusRequestEntityTooLarge, fmt.Sprintf("more than %d MiB in memory", maxDecoded>>20)}
	}
	if size > largeDecoded {
		s.large.Lock()
		defer s.large.Unlock()
		runtime.GC() // what the one before took must not add to this
	}
	if isJSON {
		err = protojson.UnmarshalOptions{DiscardUnknown: true}.Unmarshal(data, in)
	} else {
		err = proto.Unmarshal(data, in)
	}
	if err != nil {
		return nil, err
	}
	return store(isJSON), nil
}

// decodedSize estimates the memory that the messages and lists in a request are
// going to take. It may stop at maxDecoded.
func decodedSize(data []byte, isJSON bool, d protoreflect.MessageDescriptor) int {
	switch {
	case len(data) <= 32<<10:
		return 0 // small in any case
	case isJSON:
		// Without looking inside, each may be the largest: a span.
		return bytes.Count(data, []byte("{"))*(messageCost+16*fieldCost) + bytes.Count(data, []byte(","))*fieldCost
	default:
		return maxDecoded - room(data, d, maxDecoded, protowire.DefaultRecursionLimit)
	}
}

// messageSize counts the alternatives of a oneof once, because only one is there.
func messageSize(d protoreflect.MessageDescriptor) int {
	n := d.Fields().Len()
	for i := range d.Oneofs().Len() {
		n -= d.Oneofs().Get(i).Fields().Len() - 1
	}
	return messageCost + fieldCost*n
}

// room is what is left after the messages and lists inside data, and below zero
// when they do not fit. What the decoder refuses, like nesting deeper than depth,
// ends the count.
func room(data []byte, d protoreflect.MessageDescriptor, left, depth int) int {
	fields := d.Fields()
	for len(data) > 0 && left >= 0 && depth > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return left
		}
		data = data[n:]
		if n = protowire.ConsumeFieldValue(num, typ, data); n < 0 {
			return left
		}
		f := fields.ByNumber(num)
		switch {
		case f == nil:
		case f.Message() != nil && typ == protowire.BytesType:
			inside, _ := protowire.ConsumeBytes(data)
			left = room(inside, f.Message(), left-messageSize(f.Message()), depth-1)
		case f.IsList() && f.Kind() != protoreflect.Fixed64Kind && f.Kind() != protoreflect.DoubleKind:
			// Every byte may be a number or an empty text.
			left -= fieldCost * n
		}
		data = data[n:]
	}
	return left
}

func readError(err error) error {
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		return &httpError{http.StatusRequestEntityTooLarge, fmt.Sprintf("more than %d MiB", tooLarge.Limit>>20)}
	case errors.Is(err, os.ErrDeadlineExceeded):
		// Nothing is wrong with the data, so the sender should try again.
		return &httpError{http.StatusServiceUnavailable, "the request did not arrive in time"}
	}
	return err
}
