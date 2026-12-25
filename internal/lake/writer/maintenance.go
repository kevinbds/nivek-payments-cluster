package writer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/lake/iceberg"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

const scope = "github.com/kevinbds/nivek-payments-cluster/internal/lake/writer"

// maintenance keeps the tables from growing with every commit. It merges the
// small files of bronze, drops old snapshots, and deletes the files that no
// snapshot needs. Its handles are its own, so a batch waits only while merged
// files are published. In the other steps the one that loses tries again.
type maintenance struct {
	catalog *iceberg.Catalog
	compact iceberg.Compaction
	maxAge  time.Duration // a snapshot that was replaced so long ago may go,
	keep    int           // unless it is one of the newest
	grace   time.Duration // how long files stay after their last snapshot is gone
	orphans time.Duration // the age from which a file without a snapshot counts as lost
	sweep   time.Duration // how often to look for those

	tables map[string]*tended
	steps  metric.Int64Counter
}

type tended struct {
	*iceberg.Table
	compacted int64     // sequence of the version that had nothing left to merge
	sweep     time.Time // when to look for lost files
}

// cut runs a function while no batch is being committed.
func newMaintenance(catalog *iceberg.Catalog, cut func(func()), maxAge time.Duration, keep int) *maintenance {
	steps, _ := otel.Meter(scope).Int64Counter("lake.maintenance", metric.WithDescription("Maintenance of a table that found something to do, by step and outcome"))
	return &maintenance{catalog: catalog, maxAge: maxAge, keep: keep,
		// Up to 15 small files stay in each day, and a run reads at most 4 MiB.
		compact: iceberg.Compaction{MinFiles: 16, SmallBytes: 1 << 20, MaxBytes: 4 << 20, Cut: cut},
		// The longest query takes two minutes.
		grace: 3 * time.Minute, orphans: time.Hour, sweep: time.Hour,
		tables: map[string]*tended{}, steps: steps}
}

// loop takes care of every table, every so often, until ctx ends.
func (m *maintenance) loop(ctx context.Context, every time.Duration) {
	said := ""
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
		now := ""
		if err := m.run(ctx); err != nil {
			now = err.Error()
		}
		if ctx.Err() != nil {
			return
		}
		if now != said && now != "" { // once per problem
			slog.WarnContext(ctx, "maintenance of the lake", "err", now)
		}
		said = now
	}
}

func (m *maintenance) run(ctx context.Context) error {
	ctx = quiet(ctx)
	names, err := m.catalog.List(ctx)
	if err != nil {
		return err
	}
	maps.DeleteFunc(m.tables, func(name string, _ *tended) bool { return !slices.Contains(names, name) })
	var problems []error
	for _, name := range names {
		// One after another: each holds up to one row group in memory.
		if err := m.tend(ctx, name); err != nil {
			problems = append(problems, fmt.Errorf("%s: %w", name, err))
		}
		if ctx.Err() != nil {
			break
		}
	}
	return errors.Join(problems...)
}

func (m *maintenance) tend(ctx context.Context, name string) error {
	t := m.tables[name]
	if t == nil {
		loaded, err := m.catalog.Load(ctx, name)
		if err != nil {
			return err
		}
		t = &tended{Table: loaded, sweep: time.Now().Add(m.maxAge)}
		m.tables[name] = t
	} else if err := t.Refresh(ctx); err != nil {
		return err
	}
	// A step that fails does not keep the others from running.
	var problems error
	step := func(what string, f func() (int, error)) int {
		n, err := f()
		outcome := "done"
		if err != nil {
			outcome, problems = "failed", errors.Join(problems, fmt.Errorf("%s: %w", what, err))
		}
		if n > 0 || err != nil {
			m.steps.Add(ctx, 1, metric.WithAttributes(attribute.String("step", what), attribute.String("outcome", outcome)))
		}
		return n
	}
	// The files of silver and gold are as large as the query pod wants them.
	if version := t.Metadata().LastSequence; version != t.compacted && strings.HasPrefix(name, "bronze.") {
		step("compact", func() (int, error) { return t.CompactTable(ctx, m.compact) })
		t.compacted = version // its own commits are newer, so they are looked at again
	}
	dropped := step("expire", func() (int, error) { return t.Expire(ctx, m.maxAge, m.keep) })
	// It reads what every snapshot needs, so the old ones have to go first.
	if dropped < iceberg.MaxExpired && time.Now().After(t.sweep) {
		step("sweep", func() (int, error) { return t.RemoveOrphans(ctx, m.orphans) })
		t.sweep = time.Now().Add(m.sweep)
	}
	step("purge", func() (int, error) { return t.Purge(ctx, m.grace) })
	return problems
}

// quiet gives the requests of ctx a trace that nobody records. There are
// hundreds of them per run, and they would push payments out of the telemetry.
func quiet(ctx context.Context) context.Context {
	return trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{1}}))
}
