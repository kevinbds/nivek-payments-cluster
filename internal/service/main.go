package service

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/otelx"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
)

// Main runs a registered service as the whole program: until it ends or the
// system stops it, with its last telemetry sent and the exit code set.
func Main(name string, args []string) {
	run, ok := Lookup(name)
	if !ok {
		panic("no such service: " + name)
	}
	ctx, stop := platform.StopContext(context.Background())
	defer stop()
	flush, err := otelx.Start(ctx, name)
	if err != nil {
		slog.Error("telemetry", "err", err)
		os.Exit(1)
	}
	err = run(ctx, args)
	failed := err != nil && (ctx.Err() == nil || !errors.Is(err, context.Canceled))
	if failed {
		slog.Error("service stopped", "err", err)
	}
	end, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = flush(end)
	if failed {
		os.Exit(1)
	}
}
