// Package loadgen is the loadgen service: it sends payments through the HTTP
// API, at a rate chosen while it runs.
//
//	GET /v1/load   the current load and what came of it
//	PUT /v1/load   {"rate": 50, "merchants": 20, "customers": 500, "fraud": 0.03, "duplicates": 0.02, "concurrency": 32}
//
// Fields left out of the PUT get their default. Variables: LOAD_RATE is the
// rate at start (0), LOAD_SEED makes the traffic repeatable (random), and
// PAYMENTS_URL is the API (http://payments-api:8080).
package loadgen

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/payments/httpjson"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"github.com/kevinbds/nivek-payments-cluster/internal/service"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

func init() { service.Register("loadgen", run) }

// Load is how much traffic to send, and of what kind.
type Load struct {
	Rate        float64 `json:"rate"`        // payments per second, 0 stops
	Merchants   int     `json:"merchants"`   // the first ones sell most
	Customers   int     `json:"customers"`   // active at the same time; fewer means more fights for the same wallet
	Fraud       float64 `json:"fraud"`       // share of payments in fraud episodes
	Duplicates  float64 `json:"duplicates"`  // share of payments sent twice with the same key
	Concurrency int     `json:"concurrency"` // open requests at most
}

func defaults() Load {
	return Load{Merchants: 20, Customers: 500, Fraud: 0.03, Duplicates: 0.02, Concurrency: 32}
}

func (l Load) check() (errs []httpjson.FieldError) {
	limit := func(field string, v, low, high float64) {
		if !(v >= low && v <= high) {
			errs = append(errs, httpjson.FieldError{Field: field, Detail: fmt.Sprintf("must be between %g and %g", low, high)})
		}
	}
	limit("rate", l.Rate, 0, 5000)
	limit("merchants", float64(l.Merchants), 2, 1000)
	limit("customers", float64(l.Customers), 1, 1_000_000)
	limit("fraud", l.Fraud, 0, 1)
	limit("duplicates", l.Duplicates, 0, 1)
	limit("concurrency", float64(l.Concurrency), 1, 256)
	return errs
}

// Generator runs one load at a time.
type Generator struct {
	ctx    context.Context
	url    string
	client *http.Client
	seed   uint64

	mu     sync.Mutex
	sender *sender
	stop   func() // returns when the last request of the sender ended
}

// NewGenerator sends to the API at url until ctx ends.
func NewGenerator(ctx context.Context, url string, client *http.Client, seed uint64) *Generator {
	return &Generator{ctx: ctx, url: url, client: client, seed: seed, sender: newSender(defaults(), url, client), stop: func() {}}
}

// Set replaces the load. Requests of the previous one are cancelled.
func (g *Generator) Set(load Load) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.stop()
	ctx, cancel := context.WithCancel(g.ctx)
	g.seed++ // other customers each time, their wallets are full
	s, done, seed := newSender(load, g.url, g.client), make(chan struct{}), g.seed
	go func() {
		defer close(done)
		s.run(ctx, seed)
	}()
	g.sender, g.stop = s, func() { cancel(); <-done }
}

// Handler answers the routes in the package comment.
func (g *Generator) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/load", g.show)
	mux.HandleFunc("PUT /v1/load", func(w http.ResponseWriter, r *http.Request) {
		load := defaults()
		if !httpjson.Decode(w, r, 4<<10, &load) {
			return
		}
		if errs := load.check(); errs != nil {
			httpjson.Fail(w, r, http.StatusBadRequest, "invalid-load", "Some fields are not valid.", errs...)
			return
		}
		g.Set(load)
		slog.InfoContext(r.Context(), "load changed", "rate", load.Rate, "customers", load.Customers)
		g.show(w, r)
	})
	return httpjson.Problems(mux)
}

func (g *Generator) show(w http.ResponseWriter, _ *http.Request) {
	g.mu.Lock()
	s := g.sender
	g.mu.Unlock()
	httpjson.Answer(w, http.StatusOK, struct {
		Load  Load  `json:"load"`
		Stats Stats `json:"stats"`
	}{s.load, s.snapshot()})
}

func run(ctx context.Context, _ []string) error {
	load := defaults()
	var err error
	if load.Rate, err = strconv.ParseFloat(platform.Env("LOAD_RATE", "0"), 64); err != nil {
		return fmt.Errorf("LOAD_RATE: %w", err)
	}
	if errs := load.check(); errs != nil {
		return fmt.Errorf("LOAD_RATE: %s", errs[0].Detail)
	}
	seed := rand.Uint64()
	if v := platform.Env("LOAD_SEED", ""); v != "" {
		if seed, err = strconv.ParseUint(v, 10, 64); err != nil {
			return fmt.Errorf("LOAD_SEED: %w", err)
		}
	}
	transport := platform.Transport()
	transport.MaxIdleConnsPerHost = 256 // one per open request, or every request would dial
	client := &http.Client{Timeout: 10 * time.Second, Transport: otelhttp.NewTransport(transport)}
	g := NewGenerator(ctx, platform.Env("PAYMENTS_URL", "http://payments-api:8080"), client, seed)
	g.Set(load)
	defer func() { g.mu.Lock(); defer g.mu.Unlock(); g.stop() }()
	slog.Info("loadgen ready", "rate", load.Rate)
	return service.ServeHTTP(ctx, platform.PortHTTP, g.Handler(), nil)
}
