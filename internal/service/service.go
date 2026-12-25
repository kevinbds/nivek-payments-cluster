// Package service is the registry of what one binary can run. Each service
// registers itself in an init function, imported by cmd/payments-cluster.
package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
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

// HTTPClient is platform.HTTPClient with a span per request and the trace in
// its headers.
func HTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout, Transport: otelhttp.NewTransport(platform.Transport())}
}

var (
	// idle limits a connection without requests. Clients should give up first,
	// after 30 s in platform.Transport and 90 s in other Go programs: whoever
	// closes last never sends a request to a connection that is gone.
	idle = 2 * time.Minute
	// grace is for the requests in progress when the service stops.
	grace = 10 * time.Second
)

// ServeHTTP serves h on the port until ctx ends, adding /healthz (alive) and
// /readyz (ready returns nil). A nil h serves only the probes.
//
// SHUTDOWN_DELAY (default 0s) keeps serving that long after ctx ended, with
// /readyz failing. On Kubernetes new requests still arrive for a moment.
func ServeHTTP(ctx context.Context, port int, h http.Handler, ready func(context.Context) error) error {
	ln, err := platform.Listen(port)
	if err != nil {
		return err
	}
	return Serve(ctx, ln, h, ready)
}

// Serve is ServeHTTP on a listener that is already open, and closes it.
func Serve(ctx context.Context, ln net.Listener, h http.Handler, ready func(context.Context) error) error {
	delay, err := time.ParseDuration(platform.Env("SHUTDOWN_DELAY", "0s"))
	if err != nil {
		_ = ln.Close()
		return fmt.Errorf("SHUTDOWN_DELAY: %w", err)
	}
	if h == nil {
		h = http.NotFoundHandler()
	}
	// The route names the span: a path would make one name per payment.
	app := otelhttp.NewHandler(otelhttp.RouteMiddleware(h), "http", otelhttp.WithRouteTracking())
	// Not a ServeMux, which redirects paths with "//" or "..".
	root := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz":
			_, _ = w.Write([]byte("ok"))
		case "/readyz":
			err := ctx.Err()
			if err == nil && ready != nil {
				err = ready(r.Context())
			}
			if err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
			_, _ = w.Write([]byte("ok"))
		default:
			app.ServeHTTP(w, r)
		}
	})
	srv := &http.Server{Handler: root, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: idle}
	stopped := make(chan error, 1)
	go func() { stopped <- srv.Serve(ln) }()
	select {
	case err := <-stopped:
		return err
	case <-ctx.Done():
	}
	time.Sleep(delay)
	end, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()
	if err := srv.Shutdown(end); err != nil {
		// Close cancels the requests that are left, which gives back what they
		// hold, such as connections of a pool.
		slog.Warn("requests cut by the shutdown", "err", err)
		if err := srv.Close(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	}
	return nil
}
