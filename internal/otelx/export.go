package otelx

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/protobuf/encoding/protowire"
)

// sender posts OTLP requests for the three exporters and keeps one opinion on
// whether the telemetry service is there.
type sender struct {
	client   *http.Client
	endpoint string
	console  *slog.Logger // never the logger that ends up here again

	mu     sync.Mutex
	since  time.Time // when it stopped answering; zero while it answers
	warned time.Time
	lost   int
}

const (
	firstWait = 250 * time.Millisecond
	maxWait   = 4 * time.Second
	// A service that comes and goes must not fill the log with it.
	warnEvery = time.Minute
)

// send posts one request. With patience it tries again until ctx ends, while
// new spans and logs wait in the bounded queue of the SDK, or are dropped there.
func (s *sender) send(ctx context.Context, path string, body []byte, patient bool) error {
	if err := ctx.Err(); err != nil { // the service is stopping, telemetry is fine
		return err
	}
	for wait := firstWait; ; wait = min(2*wait, maxWait) {
		after, err := s.post(ctx, path, body)
		if err == nil {
			s.answered()
			return nil
		}
		s.silent(err)
		if !patient || after < 0 {
			s.gaveUp()
			return err
		}
		// Every pod notices the outage at once. They should not come back at once.
		pause := time.NewTimer(max(after, wait/2+rand.N(wait/2)))
		select {
		case <-ctx.Done():
			pause.Stop()
			s.gaveUp()
			return err
		case <-pause.C:
		}
	}
}

// post makes one attempt. A negative wait means that trying again is useless.
func (s *sender) post(ctx context.Context, path string, body []byte) (wait time.Duration, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.endpoint+path, bytes.NewReader(body))
	if err != nil {
		return -1, err
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	res, err := s.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = res.Body.Close() }()
	answer, err := io.ReadAll(io.LimitReader(res.Body, 64<<10))
	switch {
	case res.StatusCode == http.StatusOK:
		if message := refusal(answer); err == nil && message != "" {
			otel.Handle(fmt.Errorf("%s: refused in part: %s", path, message))
		}
		return 0, nil
	case res.StatusCode == http.StatusTooManyRequests, res.StatusCode >= 502 && res.StatusCode <= 504:
		seconds, _ := strconv.Atoi(res.Header.Get("Retry-After"))
		wait = min(time.Duration(max(seconds, 0))*time.Second, maxWait)
	default:
		wait = -1
	}
	return wait, fmt.Errorf("%s: %s", path, res.Status)
}

// refusal reads the message of a partial success: field 2 of field 1 in the
// answer to every kind of request.
func refusal(answer []byte) string {
	return string(field(field(answer, 1), 2))
}

func field(message []byte, want protowire.Number) []byte {
	for len(message) > 0 {
		num, typ, n := protowire.ConsumeTag(message)
		if n < 0 {
			return nil
		}
		message = message[n:]
		if num == want && typ == protowire.BytesType {
			v, _ := protowire.ConsumeBytes(message)
			return v
		}
		if n = protowire.ConsumeFieldValue(num, typ, message); n < 0 {
			return nil
		}
		message = message[n:]
	}
	return nil
}

func (s *sender) silent(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if s.since.IsZero() {
		s.since = now
		if now.Sub(s.warned) >= warnEvery {
			s.warned = now
			s.console.Warn("cannot send telemetry, the service goes on without it", "err", err)
		}
	}
}

func (s *sender) gaveUp() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lost++
}

func (s *sender) answered() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.since.IsZero() {
		return
	}
	if !s.warned.Before(s.since) { // say it is back only after saying it was gone
		s.console.Info("sending telemetry again", "after", time.Since(s.since).Round(time.Millisecond).String(), "lost_requests", s.lost)
	}
	s.since, s.lost = time.Time{}, 0
}

type spanExporter struct {
	*sender
	size int // of the last request, to allocate once
}

func (e *spanExporter) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	if len(spans) == 0 {
		return nil
	}
	b := make(enc, 0, e.size+e.size/4)
	b.spans(spans)
	e.size = len(b)
	return e.send(ctx, "/v1/traces", b, true)
}

func (e *spanExporter) Shutdown(context.Context) error { return nil }

type logExporter struct {
	*sender
	size   int
	closed atomic.Bool
}

func (e *logExporter) Export(ctx context.Context, records []sdklog.Record) error {
	if e.closed.Load() {
		return sdklog.ErrExporterShutdown
	}
	if len(records) == 0 {
		return nil
	}
	b := make(enc, 0, e.size+e.size/4)
	b.logs(records)
	e.size = len(b)
	return e.send(ctx, "/v1/logs", b, true)
}

func (e *logExporter) Shutdown(context.Context) error   { e.closed.Store(true); return nil }
func (e *logExporter) ForceFlush(context.Context) error { return nil }

type metricExporter struct {
	*sender
	size int
}

func (e *metricExporter) Temporality(k sdkmetric.InstrumentKind) metricdata.Temporality {
	return sdkmetric.DefaultTemporalitySelector(k)
}

func (e *metricExporter) Aggregation(k sdkmetric.InstrumentKind) sdkmetric.Aggregation {
	return sdkmetric.DefaultAggregationSelector(k)
}

// Export makes one attempt: the totals are cumulative, so the next report has
// everything this one had, with a better time.
func (e *metricExporter) Export(ctx context.Context, rm *metricdata.ResourceMetrics) error {
	if len(rm.ScopeMetrics) == 0 {
		return nil
	}
	b := make(enc, 0, e.size+e.size/4)
	b.metrics(rm)
	e.size = len(b)
	return e.send(ctx, "/v1/metrics", b, false)
}

func (e *metricExporter) ForceFlush(context.Context) error { return nil }
func (e *metricExporter) Shutdown(context.Context) error   { return nil }
