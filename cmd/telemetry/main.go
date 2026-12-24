// Command telemetry is the observability backend: OTLP on port 4318, PromQL,
// traces and logs on port 8080. See internal/telemetry for its configuration.
package main

import (
	"context"
	"log/slog"
	"os"
	"runtime/debug"

	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "telemetry", "pod", platform.PodName()))
	ctx, stop := platform.StopContext(context.Background())
	defer stop()
	if err := run(ctx); err != nil {
		slog.Error("telemetry stopped", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	cfg, err := telemetry.ConfigFromEnv()
	if err != nil {
		return err
	}
	if os.Getenv("GOMEMLIMIT") == "" {
		// The stores stay within their budget, garbage does not know about it.
		debug.SetMemoryLimit(2*cfg.MemoryBytes + 8<<20)
	}
	s, err := telemetry.New(cfg)
	if err != nil {
		return err
	}
	return s.Run(ctx)
}
