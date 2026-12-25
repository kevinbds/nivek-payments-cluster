package models

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/lake/iceberg"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

const scope = "github.com/kevinbds/nivek-payments-cluster/internal/lake/models"

// summaryKey of a snapshot says what the table was built from. It moves in the
// same commit as the rows, so a crash can neither skip nor repeat a change.
const summaryKey = "cluster.model"

type progress struct {
	Hash    string           `json:"hash"`
	Sources map[string]point `json:"sources"`
}

// point is a version of a table.
type point struct {
	Table    string `json:"table"` // its uuid: a table that was created again starts from zero
	Sequence int64  `json:"sequence"`
}

// Outcomes of a run.
const (
	Built   = "built"
	Current = "current" // the sources did not change
	Failed  = "failed"  // the last good version stays
	Blocked = "blocked" // a table that it reads failed
	Waiting = "waiting" // the query pod sleeps
)

// Run is what happened to a model.
type Run struct {
	Outcome     string         `json:"outcome"`
	Full        bool           `json:"full"` // from scratch, not only what is new
	At          time.Time      `json:"at"`
	TookMS      int64          `json:"took_ms"`
	RowsRead    int64          `json:"rows_read"` // in the files of the sources that were new
	RowsWritten int64          `json:"rows_written"`
	SnapshotID  int64          `json:"snapshot_id,string,omitempty"`
	Tests       map[string]int `json:"tests,omitempty"` // rows that break each one
	Error       string         `json:"error,omitempty"`
}

// Runner keeps the tables of the models up to date.
type Runner struct {
	Catalog *iceberg.Catalog
	Query   *Query
	Models  []*Model // from Load
	// Cut runs f while no batch of changes is being committed, so that what f
	// sees of the bronze tables belongs together.
	Cut func(f func())
	// BatchBytes of source files are read at a time, 16 MiB when zero. The
	// query pod has to hold the rows of a batch in memory.
	BatchBytes int64

	running sync.Mutex // one run at a time
	tables  map[string]*iceberg.Table
	columns map[string][]Column // by model
	broken  map[string]broken   // by model

	mu      sync.Mutex // guards what the routes show
	last    map[string]Run
	lineage map[string]Lineage
}

// broken is a run that only fails again while the tables do not change.
type broken struct {
	run  Run
	seen map[string]point // the tables that the model and its tests read
}

// tryAgain is when a broken model is built once more even so: the limits of the
// query pod are not the same on every day.
const tryAgain = 10 * time.Minute

// Loop builds what changed, every so often, until ctx ends.
func (r *Runner) Loop(ctx context.Context, every time.Duration) {
	said := ""
	for {
		runs, err := r.turn(ctx, false, nil, false)
		if ctx.Err() != nil {
			return
		}
		// Once per problem and not on every turn.
		if now := problems(runs, err); now != said {
			switch said = now; now {
			case "":
				slog.InfoContext(ctx, "silver and gold are up to date again")
			case ErrAsleep.Error():
				slog.InfoContext(ctx, "silver and gold wait until somebody queries the lake")
			default:
				slog.WarnContext(ctx, "silver and gold are not up to date", "err", now)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
	}
}

// problems leaves out the models that only wait for another one.
func problems(runs map[string]Run, err error) string {
	var list []string
	for _, name := range slices.Sorted(maps.Keys(runs)) {
		if run := runs[name]; run.Outcome != Blocked && run.Error != "" && !slices.Contains(list, run.Error) {
			list = append(list, run.Error)
		}
	}
	if err != nil {
		list = append(list, err.Error())
	}
	return strings.Join(list, "; ")
}

// Run builds the models whose sources changed, in order, and those that are
// broken. full writes them from scratch. only limits it to some models.
func (r *Runner) Run(ctx context.Context, full bool, only []string) (map[string]Run, error) {
	return r.turn(ctx, full, only, true)
}

// turn is Run, and leaves out what is broken unless somebody asked for it.
func (r *Runner) turn(ctx context.Context, full bool, only []string, asked bool) (map[string]Run, error) {
	r.running.Lock()
	defer r.running.Unlock()
	var err error
	cut := r.Cut
	if cut == nil {
		cut = func(f func()) { f() }
	}
	cut(func() { err = r.refresh(ctx) })
	if err != nil {
		return nil, err
	}
	awake := r.Query.awake(ctx)
	for _, m := range r.Models {
		// The lineage is worth knowing even if nothing changed. An error here
		// comes back when the model has something to do.
		if !awake || r.learn(ctx, m) != nil {
			break
		}
	}
	runs := map[string]Run{}
	for _, m := range r.Models {
		if only != nil && !slices.Contains(only, m.Name) {
			continue
		}
		run := r.run(ctx, m, runs, full, awake, asked)
		if ctx.Err() != nil {
			return runs, ctx.Err()
		}
		runs[m.Name] = run
		r.mu.Lock()
		if r.last == nil {
			r.last = map[string]Run{}
		}
		if last, ok := r.last[m.Name]; run.Outcome != Current || !ok || last.Outcome == Waiting {
			r.last[m.Name] = run
		}
		r.mu.Unlock()
	}
	return runs, nil
}

// refresh reads the current version of every table that the models use. A
// table that does not exist yet has no entry.
func (r *Runner) refresh(ctx context.Context) error {
	if r.tables == nil {
		r.tables, r.columns, r.broken = map[string]*iceberg.Table{}, map[string][]Column{}, map[string]broken{}
	}
	names := map[string]bool{}
	for _, m := range r.Models {
		names[m.Name] = true
		for _, s := range m.Sources {
			names[s] = true
		}
	}
	for name := range names {
		var err error
		if t := r.tables[name]; t != nil {
			err = t.Refresh(ctx)
		} else if t, err = r.Catalog.Load(ctx, name); err == nil {
			r.tables[name] = t
		}
		if errors.Is(err, iceberg.ErrNoTable) {
			delete(r.tables, name)
		} else if err != nil {
			return err
		}
	}
	return nil
}

// points are the versions of some tables. One that does not exist has none.
func (r *Runner) points(names []string) map[string]point {
	out := map[string]point{}
	for _, name := range names {
		if t := r.tables[name]; t != nil {
			out[name] = point{Table: t.Metadata().UUID, Sequence: t.Metadata().LastSequence}
		}
	}
	return out
}

func (r *Runner) run(ctx context.Context, m *Model, before map[string]Run, full, awake, asked bool) (run Run) {
	run = Run{Outcome: Current, At: time.Now().UTC()}
	for _, name := range slices.Concat(m.Sources, m.refers) {
		if o := before[name].Outcome; o == Failed || o == Blocked || o == Waiting {
			run.Outcome, run.Error = Blocked, fmt.Sprintf("%s: waits for %s", m.Name, name)
			return run
		}
	}
	target := r.tables[m.Name]
	now := progress{Hash: m.Hash, Sources: r.points(m.Sources)}
	var was progress
	if target != nil && target.Metadata().Current() != nil {
		_ = json.Unmarshal([]byte(target.Metadata().Current().Summary[summaryKey]), &was) // without it, everything is new
	}
	if !full && was.Hash == now.Hash && maps.Equal(was.Sources, now.Sources) {
		return run
	}
	if !awake {
		run.Outcome, run.Error = Waiting, ErrAsleep.Error()
		return run
	}
	seen := r.points(slices.Concat(m.Sources, m.refers))
	if last, ok := r.broken[m.Name]; ok && !full && !asked && maps.Equal(last.seen, seen) && time.Since(last.run.At) < tryAgain {
		return last.run
	}
	ctx, span := otel.Tracer(scope).Start(ctx, "build "+m.Name, trace.WithAttributes(attribute.String("lake.table", m.Name),
		attribute.String("code.function.name", "models.(*Runner).run"), attribute.String("code.file.path", "internal/lake/models/runner.go")))
	defer span.End()
	// Only a merge can start from what is there, and only if nothing else changed.
	run.Full = full || !m.Merge || was.Hash != now.Hash || len(was.Sources) != 1
	for name, p := range was.Sources {
		run.Full = run.Full || p.Table != now.Sources[name].Table
	}
	b := &build{Runner: r, m: m, run: &run, was: was, now: now, target: target}
	err := b.do(ctx)
	run.TookMS = time.Since(run.At).Milliseconds()
	switch {
	case err == nil:
		run.Outcome = Built
	case errors.Is(err, ErrAsleep):
		run.Outcome, run.Error = Waiting, ErrAsleep.Error()
	default:
		run.Outcome, run.Error = Failed, fmt.Sprintf("%s: %v", m.Name, err)
		if _, ok := errors.AsType[refused](err); ok || errors.Is(err, ErrTests) {
			r.broken[m.Name] = broken{run, seen}
		}
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.SetAttributes(attribute.String("outcome", run.Outcome), attribute.Bool("lake.model.full", run.Full),
		attribute.Int64("lake.model.rows_read", run.RowsRead), attribute.Int64("lake.model.rows_written", run.RowsWritten))
	attrs := metric.WithAttributes(attribute.String("lake.table", m.Name), attribute.String("outcome", run.Outcome))
	duration, _ := otel.Meter(scope).Float64Histogram("lake.model.duration", metric.WithUnit("s"), metric.WithDescription("Time to build a silver or gold table, by outcome"),
		metric.WithExplicitBucketBoundaries(.05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120))
	duration.Record(ctx, time.Since(run.At).Seconds(), attrs)
	return run
}

// typed returns the columns of a source with their types.
func (r *Runner) typed(m *Model, name string) map[string]string {
	columns := m.Declared[name]
	if len(columns) == 0 {
		columns = r.columns[name]
	}
	out := map[string]string{}
	for _, c := range columns {
		out[c.Name] = c.Type
	}
	return out
}

// learn asks once for the columns of a model and where they come from. The
// models that it reads come first.
func (r *Runner) learn(ctx context.Context, m *Model) error {
	if r.columns[m.Name] != nil {
		return nil
	}
	for _, other := range r.Models {
		if slices.Contains(m.Sources, other.Name) || slices.Contains(m.refers, other.Name) {
			if err := r.learn(ctx, other); err != nil {
				return err
			}
		}
	}
	empty := map[string]source{}
	for _, name := range m.Sources {
		empty[name] = source{Files: []file{}, Columns: r.typed(m, name)}
	}
	columns, err := r.Query.describe(ctx, m.SQL, empty)
	if err != nil {
		return err
	}
	for i, c := range columns {
		columns[i].Doc = m.Docs[c.Name]
	}
	for name := range m.Docs {
		if !slices.ContainsFunc(columns, func(c Column) bool { return c.Name == name }) {
			return fmt.Errorf("the header describes column %s, which the statement does not return", name)
		}
	}
	lineage, err := r.Query.lineage(ctx, m.SQL, empty)
	if err != nil {
		return err
	}
	r.columns[m.Name] = columns
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.lineage == nil {
		r.lineage = map[string]Lineage{}
	}
	r.lineage[m.Name] = lineage
	return nil
}

// build is one attempt to bring a table up to date.
type build struct {
	*Runner
	m        *Model
	run      *Run
	was, now progress
	target   *iceberg.Table
	schema   iceberg.Schema
	by       string // the expression that gives the partition of a row

	live  map[string][]iceberg.DataFile // the files of the next version, by partition
	fresh map[string]bool               // paths of files that no version has yet
}

var errMoved = errors.New("somebody else changed the table")

func (b *build) do(ctx context.Context) (err error) {
	if err := b.learn(ctx, b.m); err != nil {
		return err
	}
	if err := b.open(ctx); err != nil {
		return err
	}
	base := b.target.Metadata()
	b.live, b.fresh = map[string][]iceberg.DataFile{}, map[string]bool{}
	old := map[string]bool{}
	if !b.run.Full {
		files, err := b.target.Files(ctx, base.Current())
		if err != nil {
			return err
		}
		for _, f := range files {
			b.live[label(f)] = append(b.live[label(f)], f)
			old[f.Path] = true
		}
	}
	defer func() {
		// The outcome of a commit may be unknown, and then its files must stay.
		// What is garbage after all goes with the orphans.
		if err != nil && !errors.Is(err, errCommit) {
			b.drop(ctx, slices.Concat(slices.Collect(maps.Values(b.live))...))
		}
	}()
	if b.m.Merge {
		err = b.merge(ctx)
	} else {
		err = b.replace(ctx)
	}
	if err != nil {
		return err
	}
	var files []iceberg.DataFile
	for _, list := range b.live {
		for _, f := range list {
			if b.fresh[f.Path] {
				files = append(files, f)
				b.run.RowsWritten += f.Rows
			}
			delete(old, f.Path)
		}
	}
	if err := b.test(ctx, files); err != nil {
		return err
	}
	summary, err := json.Marshal(b.now)
	if err != nil {
		return err
	}
	err = b.target.Commit(ctx, func(tx *iceberg.Tx) error {
		if tx.Meta.LastSequence != base.LastSequence {
			return errMoved
		}
		tx.SetSchema(b.schema)
		gone := func(f iceberg.DataFile) bool { return b.run.Full || old[f.Path] }
		return tx.Overwrite(gone, files, map[string]string{summaryKey: string(summary)})
	})
	if err != nil && !errors.Is(err, errMoved) {
		return fmt.Errorf("%w: %w", errCommit, err)
	}
	if err == nil {
		b.run.SnapshotID = b.target.Metadata().Current().ID
	}
	return err
}

var errCommit = errors.New("commit")

// open finds or creates the table and gives ids to the columns.
func (b *build) open(ctx context.Context) error {
	fields, err := fieldsOf(b.columns[b.m.Name])
	if err != nil {
		return err
	}
	var partitions []iceberg.PartitionField
	if p := b.m.Partition; p != "" {
		i := slices.IndexFunc(fields, func(f iceberg.Field) bool { return f.Name == p })
		if i < 0 || fields[i].Type != "timestamptz" {
			return fmt.Errorf("partition: %s is not a TIMESTAMP WITH TIME ZONE of the statement", p)
		}
		partitions = []iceberg.PartitionField{{SourceID: i, Name: p + "_day", Transform: iceberg.Day}}
		b.by = "epoch_us(" + p + ") // 86400000000"
	}
	if b.target == nil {
		if b.target, err = b.Catalog.LoadOrCreate(ctx, b.m.Name, fields, partitions, nil); err != nil {
			return err
		}
		b.tables[b.m.Name] = b.target
	}
	meta := b.target.Metadata()
	b.schema = meta.Evolve(fields)
	same := len(meta.Spec().Fields) == len(partitions)
	for i, p := range partitions {
		same = same && meta.Spec().Fields[i].Name == p.Name && meta.Spec().Fields[i].SourceID == b.schema.Fields[p.SourceID].ID
	}
	if !same {
		return errors.New("the partitioning changed: delete the table to build it again")
	}
	return nil
}

// replace writes every row again.
func (b *build) replace(ctx context.Context) error {
	sources := map[string]source{}
	for _, name := range b.m.Sources {
		sources[name] = b.whole(b.m, name)
		if t := b.tables[name]; t != nil {
			files, err := t.Files(ctx, t.Metadata().Current())
			if err != nil {
				return err
			}
			for _, f := range files {
				b.run.RowsRead += f.Rows
			}
		}
	}
	return b.write(ctx, b.m.SQL, sources)
}

// whole is a source as it was when the run started.
func (b *build) whole(m *Model, name string) source {
	s := source{Columns: b.typed(m, name)}
	if t := b.tables[name]; t != nil && t.Metadata().Current() != nil {
		s.Snapshot = t.Metadata().Current().ID
	} else {
		s.Files = []file{}
	}
	return s
}

// merge brings the new changes of the source into the partitions they belong
// to. A partition with changes is written again: its rows and the new ones go
// through the same choice of the latest version, so the order of arrival, a
// repeated change or the size of the batches make no difference.
func (b *build) merge(ctx context.Context) error {
	from := b.m.Sources[0]
	src := b.tables[from]
	if src == nil {
		return nil
	}
	var after int64
	if !b.run.Full {
		after = b.was.Sources[from].Sequence
	}
	files, err := src.Added(ctx, src.Metadata(), after)
	if err != nil {
		return err
	}
	limit := b.BatchBytes
	if limit == 0 {
		limit = 16 << 20
	}
	for len(files) > 0 {
		batch, size := source{Files: []file{}, Columns: b.typed(b.m, from)}, int64(0)
		for len(files) > 0 && len(batch.Files) < 256 && (len(batch.Files) == 0 || size+files[0].Size <= limit) {
			batch.Files = append(batch.Files, file{Path: files[0].Path, Bytes: files[0].Size})
			size += files[0].Size
			b.run.RowsRead += files[0].Rows
			files = files[1:]
		}
		touched := []string{""}
		if b.by != "" {
			rows, err := b.Query.rows(ctx, "select distinct ("+b.by+")::varchar from ("+b.m.SQL+"\n)", map[string]source{from: batch})
			if err != nil {
				return err
			}
			touched = touched[:0]
			for _, r := range rows {
				s, _ := r[0].(string)
				touched = append(touched, s)
			}
		}
		var columns []string
		for _, c := range b.columns[b.m.Name] {
			columns = append(columns, `"`+c.Name+`"`)
		}
		list := strings.Join(columns, ", ")
		own := source{Files: []file{}, Columns: b.typed(b.m, b.m.Name)}
		var replaced []iceberg.DataFile
		for _, p := range touched {
			for _, f := range b.live[p] {
				own.Files = append(own.Files, file{Path: f.Path, Bytes: f.Size})
			}
			replaced = append(replaced, b.live[p]...)
			delete(b.live, p)
		}
		key := strings.Join(b.m.Key, ", ")
		sql := fmt.Sprintf("select %s from (select %s from (%s\n) union all select %s from %s) qualify row_number() over (partition by %s order by %s desc) = 1 order by %s",
			list, list, b.m.SQL, list, b.m.Name, key, b.m.Version, key)
		if err := b.write(ctx, sql, map[string]source{from: batch, b.m.Name: own}); err != nil {
			return err
		}
		b.drop(ctx, replaced)
	}
	return nil
}

// write adds the rows of a statement to the next version.
func (b *build) write(ctx context.Context, sql string, sources map[string]source) error {
	folder := b.target.Metadata().Location + "/data"
	files, err := b.Query.build(ctx, sql, sources, folder, b.schema, b.by)
	for i, f := range files {
		d, err := b.adopt(ctx, f)
		if err != nil {
			var rest []iceberg.DataFile // which drop would not find
			for _, f := range files[i:] {
				rest = append(rest, iceberg.DataFile{Path: f.Path})
			}
			b.target.RemoveFiles(ctx, rest)
			return err
		}
		b.fresh[d.Path] = true
		b.live[label(d)] = append(b.live[label(d)], d)
	}
	return err
}

// adopt describes a file of the query pod.
func (b *build) adopt(ctx context.Context, f file) (iceberg.DataFile, error) {
	var partition []any
	if b.by != "" {
		partition = []any{nil}
		if f.Partition != nil {
			day, err := strconv.ParseInt(*f.Partition, 10, 64)
			if err != nil {
				return iceberg.DataFile{}, fmt.Errorf("partition of %s: %w", f.Path, err)
			}
			partition[0] = day
		}
	}
	return b.target.Import(ctx, b.schema, f.Path, partition)
}

// drop deletes files that were written in this run and that nobody needs.
func (b *build) drop(ctx context.Context, files []iceberg.DataFile) {
	b.target.RemoveFiles(ctx, slices.DeleteFunc(files, func(f iceberg.DataFile) bool { return !b.fresh[f.Path] }))
}

// label is the partition of a file as the query pod writes it.
func label(f iceberg.DataFile) string {
	if len(f.Partition) == 0 || f.Partition[0] == nil {
		return ""
	}
	return fmt.Sprint(f.Partition[0])
}

// ErrTests means that the new rows break a test, so they were not published.
var ErrTests = errors.New("tests failed")

// test runs the tests of the model on the files that are about to be
// published. The rest of the table passed them before.
func (b *build) test(ctx context.Context, files []iceberg.DataFile) error {
	own := source{Files: []file{}, Columns: b.typed(b.m, b.m.Name)}
	for _, f := range files {
		own.Files = append(own.Files, file{Path: f.Path, Bytes: f.Size})
	}
	sources, counts := map[string]source{b.m.Name: own}, []string{}
	for _, t := range b.m.Tests {
		counts = append(counts, "(select count(*) from ("+t.SQL+"))")
		for _, name := range tablesIn(t.SQL) {
			if name != b.m.Name {
				sources[name] = b.whole(b.m, name)
			}
		}
	}
	if len(counts) == 0 {
		return nil
	}
	rows, err := b.Query.rows(ctx, "select "+strings.Join(counts, ", "), sources)
	if err != nil {
		return err
	}
	b.run.Tests = map[string]int{}
	var broken []string
	for i, t := range b.m.Tests {
		n, _ := rows[0][i].(float64)
		if b.run.Tests[t.Name] = int(n); n > 0 {
			broken = append(broken, fmt.Sprintf("%s: %d rows", t.Name, int(n)))
		}
	}
	if len(broken) > 0 {
		return fmt.Errorf("%w: %s", ErrTests, strings.Join(broken, ", "))
	}
	return nil
}
