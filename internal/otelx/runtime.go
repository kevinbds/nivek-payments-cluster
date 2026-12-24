package otelx

import (
	"context"
	"math"
	"runtime/metrics"
	"slices"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/instrumentation"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// goRuntime reports the Go runtime with the names of the semantic conventions.
// They are read once per report, straight from the runtime.
type goRuntime struct {
	start   time.Time
	samples []metrics.Sample
}

const (
	memoryTotal = iota
	memoryReleased
	memoryStacks
	memoryLimit
	heapLive
	heapGoal
	allocatedBytes
	allocatedObjects
	gcCycles
	goroutines
	gcPauses
	schedLatencies
)

func newRuntime() *goRuntime {
	r := &goRuntime{start: time.Now()}
	for _, name := range []string{
		memoryTotal:      "/memory/classes/total:bytes",
		memoryReleased:   "/memory/classes/heap/released:bytes",
		memoryStacks:     "/memory/classes/heap/stacks:bytes",
		memoryLimit:      "/gc/gomemlimit:bytes",
		heapLive:         "/gc/heap/live:bytes",
		heapGoal:         "/gc/heap/goal:bytes",
		allocatedBytes:   "/gc/heap/allocs:bytes",
		allocatedObjects: "/gc/heap/allocs:objects",
		gcCycles:         "/gc/cycles/total:gc-cycles",
		goroutines:       "/sched/goroutines:goroutines",
		gcPauses:         "/sched/pauses/total/gc:seconds",
		schedLatencies:   "/sched/latencies:seconds",
	} {
		r.samples = append(r.samples, metrics.Sample{Name: name})
	}
	return r
}

// Bounds in seconds. The runtime has many more, and the difference is of no use
// here.
var pauseBounds = []float64{1e-5, 1e-4, 1e-3, 5e-3, 0.01, 0.05, 0.1, 0.5, 1}

func (r *goRuntime) Produce(context.Context) ([]metricdata.ScopeMetrics, error) {
	metrics.Read(r.samples)
	now := time.Now()
	number := func(i int) int64 {
		if r.samples[i].Value.Kind() != metrics.KindUint64 {
			return 0 // unknown to this version of Go
		}
		return int64(min(r.samples[i].Value.Uint64(), math.MaxInt64))
	}
	point := func(v int64, attrs ...attribute.KeyValue) metricdata.DataPoint[int64] {
		return metricdata.DataPoint[int64]{Attributes: attribute.NewSet(attrs...), StartTime: r.start, Time: now, Value: v}
	}
	total := func(monotonic bool, points ...metricdata.DataPoint[int64]) metricdata.Sum[int64] {
		return metricdata.Sum[int64]{DataPoints: points, Temporality: metricdata.CumulativeTemporality, IsMonotonic: monotonic}
	}
	histogram := func(i int) metricdata.Histogram[float64] {
		p := metricdata.HistogramDataPoint[float64]{StartTime: r.start, Time: now, Bounds: pauseBounds, Sum: math.NaN()}
		p.BucketCounts = make([]uint64, len(pauseBounds)+1)
		if r.samples[i].Value.Kind() == metrics.KindFloat64Histogram {
			h := r.samples[i].Value.Float64Histogram()
			for i, n := range h.Counts {
				// By the upper end, so that a wait never looks shorter than it was.
				at, _ := slices.BinarySearch(pauseBounds, h.Buckets[i+1])
				p.BucketCounts[at] += n
				p.Count += n
			}
		}
		return metricdata.Histogram[float64]{DataPoints: []metricdata.HistogramDataPoint[float64]{p}, Temporality: metricdata.CumulativeTemporality}
	}
	kind := attribute.Key("go.memory.type")
	stacks := number(memoryStacks)
	list := []metricdata.Metrics{
		{Name: "go.memory.used", Unit: "By", Description: "Memory used by the Go runtime.",
			Data: total(false, point(stacks, kind.String("stack")), point(number(memoryTotal)-number(memoryReleased)-stacks, kind.String("other")))},
		// The one name here that is not in the conventions. The memory of a
		// WebAssembly module never shrinks, so go.memory.used hides a heap that did.
		{Name: "go.memory.heap.live", Unit: "By", Description: "Heap in use after the last garbage collection.", Data: total(false, point(number(heapLive)))},
		{Name: "go.memory.gc.goal", Unit: "By", Description: "Heap size target for the end of the GC cycle.", Data: total(false, point(number(heapGoal)))},
		{Name: "go.memory.allocated", Unit: "By", Description: "Memory allocated to the heap by the application.", Data: total(true, point(number(allocatedBytes)))},
		{Name: "go.memory.allocations", Unit: "{allocation}", Description: "Count of allocations to the heap by the application.", Data: total(true, point(number(allocatedObjects)))},
		{Name: "go.memory.gc.cycles", Unit: "{gc_cycle}", Description: "Number of completed GC cycles.", Data: total(true, point(number(gcCycles)))},
		{Name: "go.memory.gc.pause.duration", Unit: "s", Description: "Time the garbage collector stopped the program.", Data: histogram(gcPauses)},
		{Name: "go.goroutine.count", Unit: "{goroutine}", Description: "Count of live goroutines.", Data: total(false, point(number(goroutines)))},
		// With the single thread of WebAssembly this is how busy the pod is.
		{Name: "go.schedule.duration", Unit: "s", Description: "Time goroutines waited, ready to run, before running.", Data: histogram(schedLatencies)},
		{Name: "process.uptime", Unit: "s", Description: "The time the process has been running.",
			Data: metricdata.Gauge[float64]{DataPoints: []metricdata.DataPoint[float64]{{Time: now, Value: now.Sub(r.start).Seconds()}}}},
	}
	if limit := number(memoryLimit); limit != math.MaxInt64 {
		list = append(list, metricdata.Metrics{Name: "go.memory.limit", Unit: "By", Description: "Go runtime memory limit configured by the user, if a limit exists.", Data: total(false, point(limit))})
	}
	return []metricdata.ScopeMetrics{{Scope: instrumentation.Scope{Name: scope}, Metrics: list}}, nil
}
