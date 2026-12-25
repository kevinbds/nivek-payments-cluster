package telemetry

import (
	"runtime"
	"runtime/debug"
	"strconv"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/series"
	"github.com/kevinbds/nivek-payments-cluster/internal/telemetry/traces"
	"github.com/prometheus/prometheus/model/labels"
)

// collect turns the service map and the counters of this service into metrics,
// so everything the platform knows can be asked in PromQL.
func (s *Server) collect(now time.Time) {
	c := collector{s: s, now: now.UnixMilli(), previous: s.collected, start: s.started.UnixMilli()}
	for _, e := range s.traces.Graph.Edges() {
		c.edge(e)
	}
	c.self()
	s.collected = c.now
}

type collector struct {
	s                    *Server
	now, previous, start int64
}

func (c *collector) sample(kind series.Kind, name string, v float64, kv ...string) series.Sample {
	return series.Sample{Labels: labels.FromStrings(append(kv, labels.MetricName, name)...), T: c.now, V: v, Kind: kind, Start: c.start, Previous: c.previous}
}

// edge uses the names of the service graph connector of the OpenTelemetry
// Collector, which dashboards already know.
func (c *collector) edge(e traces.Edge) {
	id := []string{"client", e.Caller, "server", e.Callee}
	if e.Type != traces.Request {
		id = append(id, "connection_type", e.Type)
	}
	if e.Destination != "" {
		id = append(id, "messaging_destination_name", e.Destination)
	}
	id = id[:len(id):len(id)] // so that appending below copies
	const prefix = "traces_service_graph_request_"
	c.s.series.AppendOwn(c.sample(series.Counter, prefix+"total", float64(e.Duration.Count), id...))
	c.s.series.AppendOwn(c.sample(series.Counter, prefix+"failed_total", float64(e.Failed), id...))
	c.histogram(prefix+"server_seconds", e.Duration, id)
	if e.Type == traces.Queue {
		c.histogram(prefix+"messaging_system_seconds", e.Wait, id)
	}
}

func (c *collector) histogram(name string, h traces.Histogram, id []string) {
	point := []series.Sample{
		c.sample(series.Counter, name+"_count", float64(h.Count), id...),
		c.sample(series.Counter, name+"_sum", h.Sum, id...),
		c.sample(series.Counter, name+"_bucket", float64(h.Count), append(id, labels.BucketLabel, "+Inf")...),
	}
	total := uint64(0)
	for i, bound := range traces.Bounds {
		total += h.Buckets[i]
		point = append(point, c.sample(series.Counter, name+"_bucket", float64(total), append(id, labels.BucketLabel, strconv.FormatFloat(bound, 'f', -1, 64))...))
	}
	c.s.series.AppendOwn(point...)
}

func (c *collector) self() {
	id := []string{"job", "telemetry", "instance", platform.PodName()}
	id = id[:len(id):len(id)]
	put := func(kind series.Kind, name string, v float64, kv ...string) {
		c.s.series.AppendOwn(c.sample(kind, name, v, append(id, kv...)...))
	}
	byReason := func(name, label string, counts map[string]int64) {
		for reason, n := range counts {
			put(series.Counter, name, float64(n), label, reason)
		}
	}

	tr := c.s.traces.Stats()
	put(series.Gauge, "telemetry_traces", float64(tr.Open), "state", "open")
	put(series.Gauge, "telemetry_traces", float64(tr.Kept), "state", "kept")
	put(series.Counter, "telemetry_spans_total", float64(tr.Spans))
	byReason("telemetry_spans_discarded_total", "reason", tr.Discarded)
	byReason("telemetry_traces_judged_total", "decision", tr.Decided)
	byReason("telemetry_traces_evicted_total", "kept_by", tr.Evicted)

	lg := c.s.logs.Stats()
	put(series.Counter, "telemetry_log_records_total", float64(lg.Accepted))
	put(series.Counter, "telemetry_log_records_evicted_total", float64(lg.Evicted))

	ms := c.s.series.Stats()
	put(series.Gauge, "telemetry_series", float64(ms.Series))
	put(series.Counter, "telemetry_samples_total", float64(ms.Samples))
	put(series.Counter, "telemetry_samples_evicted_total", float64(ms.Evicted))
	byReason("telemetry_samples_rejected_total", "reason", ms.Rejected)
	for metric, r := range ms.Refused {
		put(series.Gauge, "telemetry_series_refused", float64(r.Series), "metric", metric)
		put(series.Counter, "telemetry_metric_samples_refused_total", float64(r.Samples), "metric", metric)
	}

	for store, n := range map[string]int64{"traces": tr.Bytes, "logs": lg.Bytes, "metrics": ms.Bytes} {
		put(series.Gauge, "telemetry_store_bytes", float64(n), "store", store)
	}
	readers, dropped := c.s.hub.stats()
	put(series.Gauge, "telemetry_stream_readers", float64(readers))
	put(series.Counter, "telemetry_stream_readers_dropped_total", float64(dropped))

	// The runtime metrics the other services send about themselves.
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	put(series.Gauge, "go_memory_used_bytes", float64(m.StackSys), "go_memory_type", "stack")
	put(series.Gauge, "go_memory_used_bytes", float64(m.Sys-m.HeapReleased-m.StackSys), "go_memory_type", "other")
	put(series.Gauge, "go_memory_gc_goal_bytes", float64(m.NextGC))
	put(series.Counter, "go_memory_gc_cycles_total", float64(m.NumGC))
	put(series.Gauge, "go_goroutine_count", float64(runtime.NumGoroutine()))
	put(series.Gauge, "process_uptime_seconds", float64(c.now-c.start)/1000)
	if info, ok := debug.ReadBuildInfo(); ok {
		put(series.Gauge, "target_info", 1, "service_version", platform.Env("SERVICE_VERSION", "dev"), "process_runtime_version", info.GoVersion)
	}
}
