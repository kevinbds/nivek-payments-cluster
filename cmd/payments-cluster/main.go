// Command payments-cluster is every Go service in one binary, chosen by the
// first argument. The browser downloads and compiles it once for all pods.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/otelx"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"github.com/kevinbds/nivek-payments-cluster/internal/service"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	run, ok := service.Lookup(os.Args[1])
	if !ok {
		usage()
	}
	ctx, stop := platform.StopContext(context.Background())
	defer stop()
	flush, err := otelx.Start(ctx, os.Args[1])
	if err != nil {
		slog.Error("telemetry", "err", err)
		os.Exit(1)
	}
	err = run(ctx, os.Args[2:])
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

func usage() {
	fmt.Fprintln(os.Stderr, "usage: payments-cluster <service>\n\nservices:")
	for _, n := range service.Names() {
		fmt.Fprintln(os.Stderr, "  "+n)
	}
	os.Exit(2)
}
