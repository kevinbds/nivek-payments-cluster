// Package service is the registry of what one binary can run. Each service
// registers itself in an init function, imported by cmd/payments-cluster.
package service

import (
	"context"
	"maps"
	"net/http"
	"slices"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// Run blocks until ctx ends or the service fails.
type Run func(ctx context.Context, args []string) error

var registry = map[string]Run{}

// Register adds a service. A repeated name is a programming error.
func Register(name string, r Run) {
	if _, dup := registry[name]; dup {
		panic("service registered twice: " + name)
	}
	registry[name] = r
}

// Lookup finds a service by name.
func Lookup(name string) (Run, bool) { r, ok := registry[name]; return r, ok }

// Names lists the services in alphabetical order.
func Names() []string { return slices.Sorted(maps.Keys(registry)) }

// ServeHTTP serves h on the port until ctx ends, adding /healthz (alive) and
// /readyz (ready returns nil). A nil h serves only the probes.
func ServeHTTP(ctx context.Context, port int, h http.Handler, ready func(context.Context) error) error {
	ln, err := platform.Listen(port)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if ready != nil {
			if err := ready(r.Context()); err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
		}
		_, _ = w.Write([]byte("ok"))
	})
	if h != nil {
		mux.Handle("/", otelhttp.NewHandler(h, "http", otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string { return r.Method + " " + r.URL.Path })))
	}
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	stopped := make(chan error, 1)
	go func() { stopped <- srv.Serve(ln) }()
	select {
	case err := <-stopped:
		return err
	case <-ctx.Done():
		end, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		return srv.Shutdown(end)
	}
}
