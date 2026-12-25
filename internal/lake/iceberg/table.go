package iceberg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/kevinbds/nivek-payments-cluster/internal/objectstore/s3"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

const scope = "github.com/kevinbds/nivek-payments-cluster/internal/lake/iceberg"

var (
	tracer  = otel.Tracer(scope)
	commits = func() metric.Int64Counter {
		c, _ := otel.Meter(scope).Int64Counter("lake.commits", metric.WithDescription("Attempts to publish a table version, by outcome"))
		return c
	}()
)

// Errors of a catalog.
var (
	ErrNoTable = errors.New("table does not exist")
	ErrExists  = errors.New("table already exists")
	// ErrNothing is returned by the function given to Commit to say that the
	// table already is as it should be.
	ErrNothing = errors.New("nothing to commit")
)

// Catalog finds tables under s3://<bucket>/<namespace>/<table>.
type Catalog struct {
	S3     *s3.Client
	Bucket string
}

const pointer = "metadata/version-hint.text"

func (c *Catalog) table(name string) *Table {
	return &Table{Name: name, c: c, prefix: strings.Replace(name, ".", "/", 1) + "/"}
}

// Load opens a table by its "<namespace>.<name>".
func (c *Catalog) Load(ctx context.Context, name string) (*Table, error) {
	t := c.table(name)
	return t, t.Refresh(ctx)
}

// List yields the names of every table, in order.
func (c *Catalog) List(ctx context.Context) ([]string, error) {
	var names []string
	for ns, err := range c.S3.List(ctx, c.Bucket, "", "/") {
		if err != nil {
			return nil, err
		}
		if !strings.HasSuffix(ns.Key, "/") || strings.HasPrefix(ns.Key, "_") {
			continue
		}
		for t, err := range c.S3.List(ctx, c.Bucket, ns.Key, "/") {
			if err != nil {
				return nil, err
			}
			if !strings.HasSuffix(t.Key, "/") {
				continue
			}
			// A folder without a pointer is a table whose creation never finished.
			switch _, err := c.S3.Head(ctx, c.Bucket, t.Key+pointer); {
			case err == nil:
				names = append(names, strings.Replace(strings.TrimSuffix(t.Key, "/"), "/", ".", 1))
			case !errors.Is(err, s3.ErrNotFound):
				return nil, err
			}
		}
	}
	return names, nil
}

// Create makes an empty table. The ids of the fields are assigned here, and
// partition fields refer to columns by the position given in SourceID.
func (c *Catalog) Create(ctx context.Context, name string, fields []Field, partitions []PartitionField, properties map[string]string) (*Table, error) {
	t := c.table(name)
	now := time.Now().UnixMilli()
	m := &Metadata{FormatVersion: 2, UUID: uuid.NewString(), Location: "s3://" + c.Bucket + "/" + strings.TrimSuffix(t.prefix, "/"), LastUpdatedMS: now,
		Schemas: []Schema{{Type: "struct", Fields: slices.Clone(fields)}}, Specs: []Spec{{Fields: slices.Clone(partitions)}}, LastPartitionID: 999,
		SortOrders: []sortOrder{{Fields: []any{}}}, Properties: map[string]string{}, Refs: map[string]ref{}, Snapshots: []Snapshot{}, SnapshotLog: []snapshotLog{}, MetadataLog: []metadataLog{}}
	for k, v := range properties {
		m.Properties[k] = v
	}
	for i := range m.Schemas[0].Fields {
		m.LastColumnID++
		m.Schemas[0].Fields[i].ID = m.LastColumnID
	}
	if partitions == nil {
		m.Specs[0].Fields = []PartitionField{}
	}
	for i := range m.Specs[0].Fields {
		p := &m.Specs[0].Fields[i]
		m.LastPartitionID++
		p.SourceID, p.ID = m.Schemas[0].Fields[p.SourceID].ID, m.LastPartitionID
	}
	file := "00000-" + uuid.NewString()
	if err := t.putMetadata(ctx, file, m); err != nil {
		return nil, err
	}
	switch _, err := c.S3.Put(ctx, c.Bucket, t.prefix+pointer, []byte(file), s3.Condition{Absent: true}); {
	case errors.Is(err, s3.ErrPrecondition):
		_ = c.S3.Delete(ctx, c.Bucket, t.metadataKey(file))
		return nil, ErrExists
	case err != nil:
		// The pointer may be there. Whoever asked can look.
		return nil, err
	}
	return t, t.Refresh(ctx)
}

// LoadOrCreate opens a table or creates it. When two pods create it at the
// same time, one wins and the other opens the winner's.
func (c *Catalog) LoadOrCreate(ctx context.Context, name string, fields []Field, partitions []PartitionField, properties map[string]string) (*Table, error) {
	t, err := c.Load(ctx, name)
	if !errors.Is(err, ErrNoTable) {
		return t, err
	}
	if t, err = c.Create(ctx, name, fields, partitions, properties); errors.Is(err, ErrExists) {
		return c.Load(ctx, name)
	}
	return t, err
}

// Table is a handle that remembers the last version it saw. It is safe for
// concurrent use.
type Table struct {
	Name string

	c      *Catalog
	prefix string
	commit sync.Mutex // one commit at a time per process; other pods race

	mu      sync.Mutex
	state   state
	lists   map[string][]manifest // manifest lists by path, only recent ones
	retired map[string]time.Time  // files that nobody needs, by key, and since when
}

// state is a version of the table and the ETag of the pointer that named it.
type state struct {
	meta *Metadata
	file string // name of the metadata file, without extension
	etag string
}

func (t *Table) metadataKey(file string) string {
	return t.prefix + "metadata/" + file + ".metadata.json"
}

func (t *Table) uri(key string) string { return "s3://" + t.c.Bucket + "/" + key }

func (t *Table) key(uri string) string { return strings.TrimPrefix(uri, "s3://"+t.c.Bucket+"/") }

// Metadata returns the last version seen. It may be old; see Refresh.
func (t *Table) Metadata() *Metadata { return t.current().meta }

// MetadataLocation is the URI that query engines open.
func (t *Table) MetadataLocation() string { return t.uri(t.metadataKey(t.current().file)) }

func (t *Table) current() state {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.state
}

func (t *Table) remember(s state) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.state.meta == nil || s.meta.LastUpdatedMS >= t.state.meta.LastUpdatedMS {
		t.state = s
	}
}

// Refresh reads the current version from the store.
func (t *Table) Refresh(ctx context.Context) error {
	for attempt := 1; ; attempt++ {
		b, info, err := t.c.S3.Get(ctx, t.c.Bucket, t.prefix+pointer)
		if errors.Is(err, s3.ErrNotFound) {
			return fmt.Errorf("%s: %w", t.Name, ErrNoTable)
		}
		if err != nil {
			return err
		}
		s := state{file: string(b), etag: info.ETag}
		if s.etag == t.current().etag {
			return nil
		}
		b, _, err = t.c.S3.Get(ctx, t.c.Bucket, t.metadataKey(s.file))
		if errors.Is(err, s3.ErrNotFound) && attempt < 5 {
			continue // so many commits since we read the pointer that the file was cleaned up
		}
		if err != nil {
			return err
		}
		if err := json.Unmarshal(b, &s.meta); err != nil {
			return fmt.Errorf("%s: %w", s.file, err)
		}
		t.remember(s)
		return nil
	}
}

func (t *Table) putMetadata(ctx context.Context, file string, m *Metadata) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	_, err = t.c.S3.Put(ctx, t.c.Bucket, t.metadataKey(file), b, s3.Condition{})
	return err
}

// Commit publishes the changes that f makes to the transaction. When another
// writer publishes first, f runs again over the new version, so it must decide
// from tx what to do and not from what it saw before. Files that f wrote
// before Commit stay valid across attempts. opts are for the span, such as
// links to the traces of the rows.
func (t *Table) Commit(ctx context.Context, f func(tx *Tx) error, opts ...trace.SpanStartOption) error {
	t.commit.Lock()
	defer t.commit.Unlock()
	ctx, span := tracer.Start(ctx, "commit "+t.Name, append(opts, trace.WithAttributes(attribute.String("lake.table", t.Name),
		attribute.String("code.function.name", "iceberg.(*Table).Commit"), attribute.String("code.file.path", "internal/lake/iceberg/table.go")))...)
	defer span.End()
	count := func(outcome string) {
		commits.Add(ctx, 1, metric.WithAttributes(attribute.String("lake.table", t.Name), attribute.String("outcome", outcome)))
	}
	var unsure []string // metadata files that may or may not have been published
	const maxFailures = 30
	failures := 0
	for n := 1; ; n++ {
		started := time.Now()
		base := t.current()
		for _, file := range unsure {
			if base.includes(t, file) {
				count("committed")
				return nil
			}
		}
		tx := &Tx{Meta: base.meta.clone(), t: t, ctx: ctx, base: base}
		if err := f(tx); err != nil {
			tx.discard()
			if errors.Is(err, ErrNothing) {
				return nil
			}
			span.SetStatus(codes.Error, err.Error())
			return err
		}
		file, etag, err := tx.publish()
		if err == nil {
			count("committed")
			span.SetAttributes(attribute.Int("lake.commit.attempts", n))
			if s := tx.Meta.Current(); s != nil {
				span.SetAttributes(attribute.Int64("lake.snapshot_id", s.ID))
			}
			t.remember(state{meta: tx.Meta, file: file, etag: etag})
			tx.clean()
			return nil
		}
		var pause time.Duration
		if errors.Is(err, s3.ErrPrecondition) {
			// Somebody else made progress, so there is no limit to these but ctx.
			// The pause does not grow: a loser that waits longer each time meets
			// ever more winners. It is about one attempt, to spread the writers.
			count("conflict")
			span.AddEvent("conflict", trace.WithAttributes(attribute.Int("attempt", n)))
			tx.discard()
			pause = min(time.Since(started), 400*time.Millisecond)
		} else {
			// The connection broke or the store failed. The PUT may have been
			// applied, or may still be: only the table itself can tell.
			count("unknown")
			span.AddEvent("unknown outcome", trace.WithAttributes(attribute.String("error", err.Error())))
			if file != "" {
				unsure = append(unsure, file)
			}
			if failures++; failures == maxFailures {
				span.SetStatus(codes.Error, err.Error())
				return fmt.Errorf("%s: gave up after %d failures: %w", t.Name, failures, err)
			}
			pause = time.Duration(min(5<<failures, 400)) * time.Millisecond
		}
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), err)
		case <-time.After(rand.N(pause + time.Millisecond)):
		}
		if err := t.Refresh(ctx); err != nil {
			return err
		}
	}
}

// includes tells if a metadata file is this version or one it was built on.
func (s state) includes(t *Table, file string) bool {
	return s.file == file || slices.ContainsFunc(s.meta.MetadataLog, func(l metadataLog) bool { return l.File == t.uri(t.metadataKey(file)) })
}

// manifests returns the manifest list of a snapshot.
func (t *Table) manifests(ctx context.Context, s *Snapshot) ([]manifest, error) {
	if s == nil {
		return nil, nil
	}
	t.mu.Lock()
	list, ok := t.lists[s.ManifestList]
	t.mu.Unlock()
	if ok {
		return list, nil
	}
	b, _, err := t.c.S3.Get(ctx, t.c.Bucket, t.key(s.ManifestList))
	if err != nil {
		return nil, err
	}
	if list, err = decodeManifestList(b); err != nil {
		return nil, fmt.Errorf("%s: %w", s.ManifestList, err)
	}
	t.cacheList(s.ManifestList, list)
	return list, nil
}

func (t *Table) cacheList(path string, list []manifest) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.lists == nil || len(t.lists) > 8 {
		t.lists = map[string][]manifest{}
	}
	t.lists[path] = list
}

// each calls f with every entry of a manifest, one at a time: a manifest may
// hold more of them than fit in memory.
func (t *Table) each(ctx context.Context, m manifest, f func(entry) error) error {
	b, _, err := t.c.S3.Get(ctx, t.c.Bucket, t.key(m.path))
	if err != nil {
		return err
	}
	return t.decode(b, m, f)
}

func (t *Table) decode(b []byte, m manifest, f func(entry) error) error {
	specs := t.Metadata().Specs
	i := slices.IndexFunc(specs, func(s Spec) bool { return int64(s.ID) == m.spec })
	if i < 0 {
		return fmt.Errorf("%s: unknown partition spec %d", m.path, m.spec)
	}
	if err := decodeManifest(b, m, specs[i], f); err != nil {
		return fmt.Errorf("%s: %w", m.path, err)
	}
	return nil
}

// Files lists the data files of a snapshot. A nil snapshot has none.
func (t *Table) Files(ctx context.Context, s *Snapshot) ([]DataFile, error) {
	return t.files(ctx, s, 0)
}

// Added returns the files that a version has and that entered the table after
// a sequence number. It needs no history, so expiry never gets in the way. A
// file made by compaction counts as new although its rows are not.
func (t *Table) Added(ctx context.Context, m *Metadata, after int64) ([]DataFile, error) {
	return t.files(ctx, m.Current(), after)
}

func (t *Table) files(ctx context.Context, s *Snapshot, after int64) ([]DataFile, error) {
	list, err := t.manifests(ctx, s)
	if err != nil {
		return nil, err
	}
	var files []DataFile
	for _, m := range list {
		// No entry is newer than its manifest.
		if !m.hasLive || m.sequence <= after {
			continue
		}
		if err := t.each(ctx, m, func(e entry) error {
			if e.status != deleted && e.file.sequence > after {
				files = append(files, e.file)
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}
	return files, nil
}
