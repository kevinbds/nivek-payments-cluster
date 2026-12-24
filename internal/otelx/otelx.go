// Package otelx starts traces, metrics and logs the same way in every service.
//
// It never gets in the way of the service: spans and logs wait in bounded
// queues that drop what does not fit, metrics are read every two seconds, and
// when the telemetry service is gone one line in the log says so.
//
//	OTLP_ENDPOINT      where to send, default http://telemetry:4318
//	OTEL_SDK_DISABLED  true keeps everything local
//	SERVICE_VERSION    default the revision the binary was built from
package otelx

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"runtime"
	"runtime/debug"
	"strings"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

const (
	scope = "github.com/kevinbds/nivek-payments-cluster/internal/otelx"

	// Long enough for the telemetry pod to restart. Meanwhile the queues of the
	// SDK take 2048 spans and 2048 log records.
	exportTimeout = 10 * time.Second
	batchEvery    = 500 * time.Millisecond
	metricsEvery  = 2 * time.Second
)

// Start wires the global providers and the default slog logger. Call the
// returned function before exiting so buffered spans are not lost.
func Start(ctx context.Context, service string) (func(context.Context) error, error) {
	return start(ctx, service, slog.NewJSONHandler(os.Stdout, nil), platform.HTTPClient(5*time.Second))
}

func start(ctx context.Context, service string, console slog.Handler, client *http.Client) (func(context.Context) error, error) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	console = console.WithAttrs([]slog.Attr{slog.String("service", service), slog.String("pod", platform.PodName())})
	local := slog.New(console)
	slog.SetDefault(local)
	if strings.EqualFold(os.Getenv("OTEL_SDK_DISABLED"), "true") {
		return func(context.Context) error { return nil }, nil
	}
	res, err := identity(ctx, service)
	if err != nil {
		return nil, err
	}

	to := &sender{client: client, endpoint: strings.TrimSuffix(platform.Env("OTLP_ENDPOINT", "http://telemetry:4318"), "/"), console: local}
	tp := sdktrace.NewTracerProvider(sdktrace.WithResource(res),
		sdktrace.WithBatcher(&spanExporter{sender: to}, sdktrace.WithBatchTimeout(batchEvery), sdktrace.WithExportTimeout(exportTimeout)))
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithResource(res),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(&metricExporter{sender: to}, sdkmetric.WithInterval(metricsEvery), sdkmetric.WithProducer(newRuntime()))))
	lp := sdklog.NewLoggerProvider(sdklog.WithResource(res),
		sdklog.WithProcessor(sdklog.NewBatchProcessor(&logExporter{sender: to}, sdklog.WithExportInterval(batchEvery), sdklog.WithExportTimeout(exportTimeout))))
	otel.SetTracerProvider(tp)
	otel.SetMeterProvider(mp)
	// The sender already said what matters. The rest is for debugging telemetry itself.
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) { local.Debug("telemetry export", "err", err) }))
	exported := sameLevel{otelslog.NewHandler(service, otelslog.WithLoggerProvider(lp)), console}
	slog.SetDefault(slog.New(slog.NewMultiHandler(console, exported)))

	return func(ctx context.Context) error {
		slog.SetDefault(local)
		// At the same time: the first must not use up the time of the others.
		all := []func(context.Context) error{tp.Shutdown, mp.Shutdown, lp.Shutdown}
		done := make(chan error, len(all))
		for _, stop := range all {
			go func() { done <- stop(ctx) }()
		}
		var errs []error
		for range all {
			select {
			case err := <-done:
				errs = append(errs, err)
			case <-ctx.Done():
				return errors.Join(append(errs, ctx.Err())...)
			}
		}
		return errors.Join(errs...)
	}, nil
}

// sameLevel exports what the console shows. The bridge has no level of its own
// and would send every debug line of every library.
type sameLevel struct {
	slog.Handler
	console slog.Handler
}

func (h sameLevel) Enabled(ctx context.Context, l slog.Level) bool {
	return h.console.Enabled(ctx, l) && h.Handler.Enabled(ctx, l)
}

func (h sameLevel) WithAttrs(a []slog.Attr) slog.Handler {
	return sameLevel{h.Handler.WithAttrs(a), h.console}
}

func (h sameLevel) WithGroup(name string) slog.Handler {
	return sameLevel{h.Handler.WithGroup(name), h.console}
}

// identity describes this process. PromQL finds it in target_info.
func identity(ctx context.Context, service string) (*resource.Resource, error) {
	version := os.Getenv("SERVICE_VERSION")
	attrs := []attribute.KeyValue{
		attribute.String("service.name", service),
		attribute.String("service.instance.id", platform.PodName()),
		attribute.String("process.runtime.name", "go"),
		attribute.String("process.runtime.version", runtime.Version()),
		attribute.String("process.runtime.description", runtime.GOOS+"/"+runtime.GOARCH),
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			if s.Key == "vcs.revision" {
				attrs = append(attrs, attribute.String("vcs.ref.head.revision", s.Value))
				if version == "" {
					version = s.Value[:min(len(s.Value), 12)]
				}
			}
		}
	}
	if version == "" {
		version = "dev"
	}
	return resource.New(ctx, resource.WithTelemetrySDK(), resource.WithAttributes(append(attrs, attribute.String("service.version", version))...))
}
