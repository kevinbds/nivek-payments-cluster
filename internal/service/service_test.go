//go:build !js

package service_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/service"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func serve(t *testing.T, h http.Handler) (url string, stop func() error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	_ = l.Close()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- service.ServeHTTP(ctx, port, h, nil) }()
	url = "http://127.0.0.1:" + strconv.Itoa(port)
	for end := time.Now().Add(5 * time.Second); status(url+"/readyz") != 200; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("not ready")
		}
	}
	return url, func() error { cancel(); return <-done }
}

func status(url string) int {
	res, err := http.Get(url)
	if err != nil {
		return 0
	}
	_, _ = io.Copy(io.Discard, res.Body)
	_ = res.Body.Close()
	return res.StatusCode
}

func TestSpanHasTheRoute(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	mux := http.NewServeMux()
	mux.HandleFunc("GET /payments/{id}", func(http.ResponseWriter, *http.Request) {})
	url, stop := serve(t, mux)
	if s := status(url + "/payments/42"); s != 200 {
		t.Fatal(s)
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	all := spans.Ended()
	if len(all) != 1 || all[0].Name() != "GET /payments/{id}" {
		t.Fatal(all)
	}
	var route string
	for _, a := range all[0].Attributes() {
		if a.Key == attribute.Key("http.route") {
			route = a.Value.AsString()
		}
	}
	if route != "/payments/{id}" {
		t.Fatal(route)
	}
}

func TestPathsArriveUntouched(t *testing.T) {
	var got string
	url, _ := serve(t, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { got = r.URL.Path }))
	if s := status(url + "/lake/a//b"); s != 200 || got != "/lake/a//b" {
		t.Fatal(s, got)
	}
}

// An open stream and an unused connection must not turn a stop into a failure.
func TestStop(t *testing.T) {
	t.Setenv("SHUTDOWN_DELAY", "300ms")
	url, stop := serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/follow" {
			_ = http.NewResponseController(w).Flush()
			<-r.Context().Done()
		}
	}))
	res, err := http.Get(url + "/follow")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	c, err := net.Dial("tcp", url[len("http://"):])
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	done := make(chan error, 1)
	go func() { done <- stop() }()
	time.Sleep(100 * time.Millisecond)
	if ready, app := status(url+"/readyz"), status(url+"/"); ready != 503 || app != 200 {
		t.Fatalf("while stopping: /readyz %d, / %d", ready, app)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
