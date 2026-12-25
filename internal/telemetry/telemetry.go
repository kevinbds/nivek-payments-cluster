// Package telemetry is the observability backend of the platform in one
// process: it receives OTLP, keeps traces, logs and metrics in memory within a
// fixed budget, and answers PromQL and trace queries.
//
// Configuration:
//
//	TELEMETRY_MEMORY_MIB         memory for data, shared by the three stores (48)
//	TELEMETRY_RETENTION          how long samples of metrics live (1h)
//	TELEMETRY_MAX_SERIES         series in total (10000)
//	TELEMETRY_TRACES_PER_SECOND  ordinary traces to keep, besides errors and slow ones (5);
//	                             0.001 for almost none
//	TELEMETRY_RULES_FILE         alerting rules that replace the built-in ones
//	NATS_MONITOR_URL             monitoring endpoint of the queue (http://nats:8080)
package telemetry

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/logs"
	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/rules"
	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/series"
	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/traces"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
)

const (
	decideEvery  = time.Second
	collectEvery = 5 * time.Second

	// One query may load this many samples, 16 MiB. The engine also counts what
	// it adds up on the way to a small answer.
	maxQuerySamples = 1_000_000
	queryTimeout    = 10 * time.Second
	parallelQueries = 2
)

// Config of the service. Zero fields get defaults.
type Config struct {
	MemoryBytes     int64
	Retention       time.Duration
	MaxSeries       int
	TracesPerSecond float64
	Rules           []byte
	QueueURL        string           // monitoring endpoint of NATS, empty to ignore the queue
	Now             func() time.Time // for tests
}

// ConfigFromEnv reads the variables described at the top of the package.
func ConfigFromEnv() (Config, error) {
	var c Config
	mib, err := strconv.ParseInt(platform.Env("TELEMETRY_MEMORY_MIB", "48"), 10, 64)
	if err != nil || mib < 4 {
		return c, fmt.Errorf("TELEMETRY_MEMORY_MIB: want a number of at least 4, got %q", os.Getenv("TELEMETRY_MEMORY_MIB"))
	}
	c.MemoryBytes = mib << 20
	if c.Retention, err = time.ParseDuration(platform.Env("TELEMETRY_RETENTION", "1h")); err != nil || c.Retention < time.Minute {
		return c, fmt.Errorf("TELEMETRY_RETENTION: want a duration of at least 1m, got %q", os.Getenv("TELEMETRY_RETENTION"))
	}
	if c.MaxSeries, err = strconv.Atoi(platform.Env("TELEMETRY_MAX_SERIES", "10000")); err != nil || c.MaxSeries < 1 {
		return c, fmt.Errorf("TELEMETRY_MAX_SERIES: want a number of at least 1, got %q", os.Getenv("TELEMETRY_MAX_SERIES"))
	}
	// NaN is not above 0 either.
	if c.TracesPerSecond, err = strconv.ParseFloat(platform.Env("TELEMETRY_TRACES_PER_SECOND", "5"), 64); err != nil || !(c.TracesPerSecond > 0) {
		return c, fmt.Errorf("TELEMETRY_TRACES_PER_SECOND: want a number above 0, got %q", os.Getenv("TELEMETRY_TRACES_PER_SECOND"))
	}
	if file := os.Getenv("TELEMETRY_RULES_FILE"); file != "" {
		if c.Rules, err = os.ReadFile(file); err != nil {
			return c, err
		}
	}
	c.QueueURL = platform.Env("NATS_MONITOR_URL", "http://nats:8080")
	return c, nil
}

// Server is the whole service without its sockets.
type Server struct {
	cfg     Config
	started time.Time

	traces *traces.Store
	logs   *logs.Store
	series *series.Store
	writer *series.Writer
	engine *promql.Engine
	parser parser.Parser
	rules  *rules.Engine
	hub    *hub

	receiving chan struct{} // one slot per request being decoded
	large     sync.Mutex    // held to decode a large request
	querying  chan struct{} // one slot per running query
	collected int64         // time of the previous collect
}

// New builds a server.
func New(cfg Config) (*Server, error) {
	if cfg.MemoryBytes == 0 {
		cfg.MemoryBytes = 48 << 20
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Rules == nil {
		cfg.Rules = rules.Default
	}
	s := &Server{
		cfg: cfg, started: cfg.Now(),
		traces:    traces.New(traces.Config{MaxBytes: cfg.MemoryBytes * 40 / 100, PerSecond: cfg.TracesPerSecond}, cfg.Now),
		logs:      logs.New(cfg.MemoryBytes * 15 / 100),
		series:    series.New(series.Limits{MaxBytes: cfg.MemoryBytes * 45 / 100, MaxSeries: cfg.MaxSeries, Retention: cfg.Retention}, cfg.Now),
		parser:    parser.NewParser(parser.Options{}),
		hub:       newHub(),
		receiving: make(chan struct{}, parallelReceives),
		querying:  make(chan struct{}, parallelQueries),
	}
	s.writer = series.NewWriter(s.series)
	s.engine = promql.NewEngine(promql.EngineOpts{Logger: slog.New(slog.DiscardHandler), MaxSamples: maxQuerySamples, Timeout: queryTimeout,
		LookbackDelta: 5 * time.Minute, EnableAtModifier: true, EnableNegativeOffset: true, Parser: s.parser,
		NoStepSubqueryIntervalFn: func(int64) int64 { return (10 * time.Second).Milliseconds() }})
	var err error
	s.rules, err = rules.Load(cfg.Rules, s.vector, func(l labels.Labels, at time.Time, v float64) {
		s.series.AppendOwn(series.Sample{Labels: l, T: at.UnixMilli(), V: v})
	})
	return s, err
}

// vector evaluates an instant query for the rules and the service map.
func (s *Server) vector(ctx context.Context, expr string, at time.Time) (promql.Vector, error) {
	q, err := s.engine.NewInstantQuery(ctx, s.series, nil, expr, at)
	if err != nil {
		return nil, err
	}
	defer q.Close()
	res := q.Exec(ctx)
	if res.Err != nil {
		return nil, res.Err
	}
	switch v := res.Value.(type) {
	case promql.Vector:
		return append(promql.Vector(nil), v...), nil // Close recycles the original
	case promql.Scalar:
		return promql.Vector{{T: v.T, F: v.V}}, nil
	default:
		return nil, fmt.Errorf("the expression gives a %s", res.Value.Type())
	}
}

// Receiver is the OTLP/HTTP endpoint, port 4318.
func (s *Server) Receiver() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/traces", s.receiveTraces)
	mux.HandleFunc("POST /v1/metrics", s.receiveMetrics)
	mux.HandleFunc("POST /v1/logs", s.receiveLogs)
	return mux
}

// API answers queries, port 8080.
func (s *Server) API() http.Handler {
	mux := http.NewServeMux()
	ok := func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }
	mux.HandleFunc("GET /healthz", ok)
	mux.HandleFunc("GET /readyz", ok)
	for _, method := range []string{"GET", "POST"} { // Grafana sends long queries with POST
		mux.Handle(method+" /api/v1/query", s.query(s.instantQuery))
		mux.Handle(method+" /api/v1/query_range", s.query(s.rangeQuery))
		mux.Handle(method+" /api/v1/query_exemplars", s.limited(prometheus(s.exemplars)))
		mux.Handle(method+" /api/v1/series", s.limited(prometheus(s.seriesLabels)))
		mux.Handle(method+" /api/v1/labels", s.limited(prometheus(s.labelNames)))
	}
	mux.Handle("GET /api/v1/label/{name}/values", s.limited(prometheus(s.labelValues)))
	mux.Handle("GET /api/v1/metadata", prometheus(s.metadata))
	mux.Handle("GET /api/v1/alerts", prometheus(s.alerts))
	mux.Handle("GET /api/v1/rules", prometheus(s.ruleGroups))
	mux.HandleFunc("GET /api/traces", s.findTraces)
	mux.HandleFunc("GET /api/traces/{id}", s.getTrace)
	mux.HandleFunc("GET /api/logs", s.findLogs)
	mux.HandleFunc("GET /api/graph", s.graph)
	mux.HandleFunc("GET /api/stream", s.stream)
	return mux
}

func newHTTPServer(ctx context.Context, h http.Handler) *http.Server {
	return &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second,
		// Whoever stops reading must not hold an answer in memory. Streams set
		// their own deadline.
		WriteTimeout: 30 * time.Second,
		// Streams end with the service instead of holding it back.
		BaseContext: func(net.Listener) context.Context { return ctx }}
}

// Run serves both ports until ctx ends.
func (s *Server) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	failed := make(chan error, 2)
	var servers []*http.Server
	for port, h := range map[int]http.Handler{platform.PortOTLP: s.Receiver(), platform.PortHTTP: s.API()} {
		ln, err := platform.Listen(port)
		if err != nil {
			return err
		}
		srv := newHTTPServer(ctx, h)
		servers = append(servers, srv)
		go func() { failed <- srv.Serve(ln) }()
	}
	go s.maintain(ctx)
	if s.cfg.QueueURL != "" {
		go s.watchQueue(ctx)
	}
	slog.Info("telemetry ready", "memory_mib", s.cfg.MemoryBytes>>20)

	var err error
	select {
	case err = <-failed:
	case <-ctx.Done():
	}
	cancel()
	end, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()
	for _, srv := range servers {
		if srv.Shutdown(end) != nil {
			// A request was still running. Cutting it is part of stopping.
			_ = srv.Close()
		}
	}
	return err
}

func (s *Server) maintain(ctx context.Context) {
	tick := time.NewTicker(decideEvery)
	defer tick.Stop()
	var collected time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		now := s.cfg.Now()
		s.traces.Maintain()
		if now.Sub(collected) >= collectEvery {
			collected = now
			s.collect(now)
			s.series.Maintain()
		}
		s.rules.Tick(ctx, now)
	}
}
