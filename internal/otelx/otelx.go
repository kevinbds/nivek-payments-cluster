// Package otelx starts traces, metrics and logs the same way in every service.
package otelx

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// Start wires the global providers and the default slog logger. With
// OTEL_SDK_DISABLED=true everything stays local. Call the returned function
// before exiting so buffered spans are not lost.
func Start(ctx context.Context, service string) (func(context.Context) error, error) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	console := slog.NewJSONHandler(os.Stdout, nil)
	slog.SetDefault(slog.New(console).With("service", service, "pod", platform.PodName()))
	if strings.EqualFold(os.Getenv("OTEL_SDK_DISABLED"), "true") {
		return func(context.Context) error { return nil }, nil
	}

	endpoint := platform.Env("OTLP_ENDPOINT", "http://telemetry:4318")
	client := platform.HTTPClient(5 * time.Second)
	res := resource.NewSchemaless(
		attribute.String("service.name", service),
		attribute.String("service.instance.id", platform.PodName()),
		attribute.String("service.version", platform.Env("SERVICE_VERSION", "dev")),
	)

	traces, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(endpoint+"/v1/traces"), otlptracehttp.WithHTTPClient(client))
	if err != nil {
		return nil, err
	}
	metrics, err := otlpmetrichttp.New(ctx, otlpmetrichttp.WithEndpointURL(endpoint+"/v1/metrics"), otlpmetrichttp.WithHTTPClient(client))
	if err != nil {
		return nil, err
	}
	logs, err := otlploghttp.New(ctx, otlploghttp.WithEndpointURL(endpoint+"/v1/logs"), otlploghttp.WithHTTPClient(client))
	if err != nil {
		return nil, err
	}

	tp := sdktrace.NewTracerProvider(sdktrace.WithResource(res), sdktrace.WithBatcher(traces, sdktrace.WithBatchTimeout(500*time.Millisecond)))
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithResource(res), sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metrics, sdkmetric.WithInterval(2*time.Second))))
	lp := sdklog.NewLoggerProvider(sdklog.WithResource(res), sdklog.WithProcessor(sdklog.NewBatchProcessor(logs, sdklog.WithExportInterval(500*time.Millisecond))))
	otel.SetTracerProvider(tp)
	otel.SetMeterProvider(mp)
	// Export errors only matter to whoever is debugging telemetry itself.
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) { slog.New(console).Debug("telemetry export", "err", err) }))
	slog.SetDefault(slog.New(slog.NewMultiHandler(console, otelslog.NewHandler(service, otelslog.WithLoggerProvider(lp)))).With("service", service, "pod", platform.PodName()))

	return func(ctx context.Context) error {
		return errors.Join(tp.Shutdown(ctx), mp.Shutdown(ctx), lp.Shutdown(ctx))
	}, nil
}
