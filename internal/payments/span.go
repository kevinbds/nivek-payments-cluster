package payments

import (
	"context"
	"log/slog"

	"github.com/kevinbds/nivek-payments-cluster/internal/otelx"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// Span starts a span that knows which line of this repository opened it. End
// it with the function returned.
func Span(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, func(error)) {
	ctx, span := otel.Tracer(scope).Start(ctx, name, otelx.Code(1), trace.WithAttributes(attrs...))
	return ctx, func(err error) {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}
}

// Log writes the line of a payment that went through a service, with its trace.
// A payment that is not traced has no line either: an import traces the first
// of each batch, and a line for each of a million rows would bury the others.
func Log(ctx context.Context, msg string, args ...any) {
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() && !sc.IsSampled() {
		return
	}
	slog.InfoContext(ctx, msg, args...)
}
