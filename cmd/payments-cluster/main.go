// Command payments-cluster is every Go service in one binary, chosen by the
// first argument. The browser downloads and compiles it once for all pods.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/otelx"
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
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	flush, err := otelx.Start(ctx, os.Args[1])
	if err != nil {
		slog.Error("telemetry", "err", err)
		os.Exit(1)
	}
	err = run(ctx, os.Args[2:])
	end, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = flush(end)
	if err != nil {
		slog.Error("service stopped", "err", err)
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
