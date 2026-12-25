// Command lake-writer moves changes into the lake and builds silver and gold.
// It is an image of its own because the table format adds code that no other
// pod needs.
package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/lake/writer"
	"github.com/kevinbds/nivek-payments-cluster/internal/otelx"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
)

func main() {
	ctx, stop := platform.StopContext(context.Background())
	defer stop()
	flush, err := otelx.Start(ctx, "lake-writer")
	if err != nil {
		slog.Error("telemetry", "err", err)
		os.Exit(1)
	}
	err = writer.Run(ctx, os.Args[1:])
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
