// Command broker embeds the official NATS server. In the browser it accepts
// connections from the kernel; on Linux the regular nats image does this job.
package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"github.com/nats-io/nats-server/v2/server"
)

func main() {
	if err := run(); err != nil {
		slog.Error("broker stopped", "err", err)
		os.Exit(1)
	}
}

func run() error {
	maxMem, err := strconv.ParseInt(platform.Env("NATS_MAX_MEMORY_MIB", "16"), 10, 64)
	if err != nil {
		return err
	}
	maxStore, err := strconv.ParseInt(platform.Env("NATS_MAX_STORE_MIB", "256"), 10, 64)
	if err != nil {
		return err
	}
	// The server confirms a message before it is on the disk, and whoever sent it
	// forgets it then. A power cut loses what came after the last sync. The option
	// that syncs every message opens files with O_SYNC, which js/wasm refuses.
	s, err := server.NewServer(&server.Options{ServerName: platform.PodName(), DontListen: true, NoSigs: true, JetStream: true,
		StoreDir: platform.Env("NATS_STORE_DIR", "/data"), SyncInterval: 250 * time.Millisecond, JetStreamMaxMemory: maxMem << 20, JetStreamMaxStore: maxStore << 20})
	if err != nil {
		return err
	}
	s.ConfigureLogger()
	s.Start()
	if !s.ReadyForConnections(20 * time.Second) {
		return os.ErrDeadlineExceeded
	}
	clients, err := platform.Listen(platform.PortNATS)
	if err != nil {
		return err
	}
	// Same monitoring endpoints as the stock server: /varz, /connz, /jsz, /healthz.
	mux := http.NewServeMux()
	mux.HandleFunc("/varz", s.HandleVarz)
	mux.HandleFunc("/connz", s.HandleConnz)
	mux.HandleFunc("/subsz", s.HandleSubsz)
	mux.HandleFunc("/jsz", s.HandleJsz)
	mux.HandleFunc("/healthz", s.HandleHealthz)
	mux.HandleFunc("/readyz", s.HandleHealthz)
	monitor, err := platform.Listen(platform.PortHTTP)
	if err != nil {
		return err
	}
	go func() { _ = http.Serve(monitor, mux) }()
	ctx, stop := platform.StopContext(context.Background())
	defer stop()
	context.AfterFunc(ctx, func() { _ = clients.Close() })
	slog.Info("broker ready", "version", server.VERSION)
	for {
		c, err := clients.Accept()
		if ctx.Err() != nil {
			// Writes the state of the streams to the volume.
			s.Shutdown()
			s.WaitForShutdown()
			return nil
		}
		if err != nil {
			return err
		}
		in, err := s.InProcessConn()
		if err != nil {
			_ = c.Close()
			slog.Error("connection refused", "err", err)
			continue
		}
		go pipe(c, in)
	}
}

// pipe copies both ways and closes both sides when either one ends.
func pipe(a, b net.Conn) {
	done := make(chan struct{}, 2)
	cp := func(dst, src net.Conn) { _, _ = io.Copy(dst, src); done <- struct{}{} }
	go cp(a, b)
	go cp(b, a)
	<-done
	_ = a.Close()
	_ = b.Close()
	<-done
}
