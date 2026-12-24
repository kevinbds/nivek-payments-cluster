package otelx

import (
	"runtime"
	"strings"
	"sync"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

var (
	places sync.Map // program counter to trace.SpanStartEventOption

	// root is what comes before the path in the repository: a directory, or
	// the module path when built with -trimpath.
	root = sync.OnceValue(func() string {
		_, file, _, _ := runtime.Caller(0)
		return strings.TrimSuffix(file, "internal/otelx/code.go")
	})
)

// Code says which line of this repository opened a span, so that the trace view
// can show its source:
//
//	ctx, span := tracer.Start(ctx, "score payment", otelx.Code(0))
//
// skip is the number of callers to pass over: 1 in a helper that opens spans
// for others.
func Code(skip int) trace.SpanStartEventOption {
	var pc [1]uintptr
	if runtime.Callers(skip+2, pc[:]) == 0 {
		return trace.WithAttributes()
	}
	if o, ok := places.Load(pc[0]); ok {
		if o, ok := o.(trace.SpanStartEventOption); ok {
			return o
		}
	}
	f, _ := runtime.CallersFrames(pc[:]).Next()
	o := trace.WithAttributes(
		attribute.String("code.function.name", f.Function),
		attribute.String("code.file.path", strings.TrimPrefix(f.File, root())),
		attribute.Int("code.line.number", f.Line),
	)
	places.Store(pc[0], o)
	return o
}
