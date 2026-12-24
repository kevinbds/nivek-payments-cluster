package iceberg

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/kevinbds/nivek-payments-cluster/internal/lake/parquet"
	"github.com/kevinbds/nivek-payments-cluster/internal/objectstore/s3"
)

// Operations of a snapshot.
const (
	opAppend    = "append"
	opReplace   = "replace"
	opOverwrite = "overwrite"
)

const (
	// keepMetadata is how many old metadata files stay, for readers that
	// already have the name of one.
	keepMetadata = 20
	// maxManifests is when an append also merges the manifests, so planning a
	// query does not get slower with every micro-batch.
	maxManifests = 16
	// inherited is the prefix of summary keys that every new snapshot copies
	// from the previous one: progress must outlive compaction and expiry.
	inherited = "cluster."
)

// Tx is one attempt to change a table. Meta is the version being built.
type Tx struct {
	Meta *Metadata

	t       *Table
	ctx     context.Context
	base    state
	written []string // keys of files that only matter if this attempt wins
	removed []string // keys to delete after it wins
}

// Base is the snapshot this attempt starts from, nil when the table is empty.
func (tx *Tx) Base() *Snapshot { return tx.base.meta.Current() }

// Set changes a table property. An empty value removes it.
func (tx *Tx) Set(key, value string) {
	if value == "" {
		delete(tx.Meta.Properties, key)
		return
	}
	tx.Meta.Properties[key] = value
}

// ErrColumnType means that a column already exists with another type.
var ErrColumnType = errors.New("the column has another type")

// AddColumns adds the columns that the table does not have yet, always
// optional.
func (tx *Tx) AddColumns(fields []Field) error {
	s := tx.Meta.Schema()
	s.Fields = slices.Clone(s.Fields)
	changed := false
	for _, f := range fields {
		if have, ok := s.Lookup(f.Name); ok {
			if have.Type != f.Type {
				return fmt.Errorf("%s: column %s is %s, not %s: %w", tx.t.Name, f.Name, have.Type, f.Type, ErrColumnType)
			}
			continue
		}
		tx.Meta.LastColumnID++
		f.ID, f.Required = tx.Meta.LastColumnID, false
		s.Fields = append(s.Fields, f)
		changed = true
	}
	if !changed {
		return nil
	}
	for _, old := range tx.Meta.Schemas {
		s.ID = max(s.ID, old.ID+1)
	}
	tx.Meta.Schemas = append(tx.Meta.Schemas, s)
	tx.Meta.CurrentSchemaID = s.ID
	return nil
}

// Evolve gives ids to the columns of a table that will be written from
// scratch. A column that stays as it is keeps its id. Any other gets a new one,
// because old snapshots still describe the old column.
func (m *Metadata) Evolve(fields []Field) Schema {
	s, next := Schema{Type: "struct", ID: m.CurrentSchemaID, Fields: slices.Clone(fields)}, m.LastColumnID
	for i := range s.Fields {
		f := &s.Fields[i]
		if have, ok := m.Schema().Lookup(f.Name); ok && have.Type == f.Type {
			f.ID = have.ID
			continue
		}
		next++
		f.ID = next
	}
	if slices.Equal(s.Fields, m.Schema().Fields) {
		return s
	}
	for _, old := range m.Schemas {
		s.ID = max(s.ID, old.ID+1)
	}
	return s
}

// SetSchema makes s, from Evolve, the current columns. Every file must be
// replaced in the same transaction.
func (tx *Tx) SetSchema(s Schema) {
	if s.ID == tx.Meta.CurrentSchemaID {
		return
	}
	for _, f := range s.Fields {
		tx.Meta.LastColumnID = max(tx.Meta.LastColumnID, f.ID)
	}
	tx.Meta.Schemas = append(tx.Meta.Schemas, s)
	tx.Meta.CurrentSchemaID = s.ID
}

// Append adds data files.
func (tx *Tx) Append(files []DataFile, summary map[string]string) error {
	list, err := tx.t.manifests(tx.ctx, tx.Base())
	if err != nil {
		return err
	}
	id := newSnapshotID()
	entries := make([]entry, len(files))
	for i, f := range files {
		entries[i] = entry{status: added, file: f}
	}
	kept := slices.DeleteFunc(slices.Clone(list), func(m manifest) bool { return !m.hasLive })
	if len(kept) >= maxManifests {
		var live []entry
		for _, m := range kept {
			old, err := tx.t.entries(tx.ctx, m)
			if err != nil {
				return err
			}
			live = append(live, survivors(old)...)
		}
		merged, err := tx.putManifest(live, id)
		if err != nil {
			return err
		}
		kept = []manifest{merged}
	}
	fresh, err := tx.putManifest(entries, id)
	if err != nil {
		return err
	}
	return tx.snapshot(id, opAppend, append(kept, fresh), files, nil, summary)
}

func survivors(entries []entry) []entry {
	var live []entry
	for _, e := range entries {
		if e.status != deleted {
			live = append(live, entry{status: existing, file: e.file})
		}
	}
	return live
}

// Overwrite replaces every file that remove selects with new ones.
func (tx *Tx) Overwrite(remove func(DataFile) bool, files []DataFile, summary map[string]string) error {
	_, err := tx.rewrite(opOverwrite, remove, files, summary)
	return err
}

// errGone means that a file to be compacted is not in the table anymore.
var errGone = errors.New("files changed since they were read")

// Compact replaces files with others that hold the same rows.
func (tx *Tx) Compact(old, files []DataFile, summary map[string]string) error {
	paths := map[string]bool{}
	for _, f := range old {
		paths[f.Path] = true
	}
	n, err := tx.rewrite(opReplace, func(f DataFile) bool { return paths[f.Path] }, files, summary)
	if err == nil && n != len(old) {
		// Another pod compacted them. Adding ours would duplicate the rows.
		return errGone
	}
	return err
}

func (tx *Tx) rewrite(op string, remove func(DataFile) bool, files []DataFile, summary map[string]string) (int, error) {
	list, err := tx.t.manifests(tx.ctx, tx.Base())
	if err != nil {
		return 0, err
	}
	id := newSnapshotID()
	var next []manifest
	var gone []DataFile
	for _, m := range list {
		if !m.hasLive {
			continue
		}
		entries, err := tx.t.entries(tx.ctx, m)
		if err != nil {
			return 0, err
		}
		live, before := survivors(entries), len(gone)
		for i := range live {
			if remove(live[i].file) {
				live[i].status = deleted
				gone = append(gone, live[i].file)
			}
		}
		if len(gone) == before {
			next = append(next, m)
			continue
		}
		changed, err := tx.putManifest(live, id)
		if err != nil {
			return 0, err
		}
		next = append(next, changed)
	}
	if len(files) > 0 {
		entries := make([]entry, len(files))
		for i, f := range files {
			entries[i] = entry{status: added, file: f}
		}
		m, err := tx.putManifest(entries, id)
		if err != nil {
			return 0, err
		}
		next = append(next, m)
	}
	return len(gone), tx.snapshot(id, op, next, files, gone, summary)
}

func newSnapshotID() int64 { return rand.Int64N(1<<62) + 1 }

func (tx *Tx) putManifest(entries []entry, snapshot int64) (manifest, error) {
	b, m, err := encodeManifest(entries, tx.Meta.Spec(), tx.Meta.Schema(), snapshot, tx.Meta.LastSequence+1)
	if err != nil {
		return m, err
	}
	key := tx.t.prefix + "metadata/" + uuid.NewString() + "-m0.avro"
	m.path = tx.t.uri(key)
	return m, tx.put(key, b)
}

func (tx *Tx) put(key string, b []byte) error {
	tx.written = append(tx.written, key)
	_, err := tx.t.c.S3.Put(tx.ctx, tx.t.c.Bucket, key, b, s3.Condition{})
	return err
}

func (tx *Tx) snapshot(id int64, op string, list []manifest, plus, minus []DataFile, extra map[string]string) error {
	if tx.Meta.CurrentSnapshotID != tx.base.meta.CurrentSnapshotID {
		return errors.New("a transaction creates at most one snapshot")
	}
	base := tx.Base()
	tx.Meta.LastSequence++
	s := Snapshot{ID: id, Sequence: tx.Meta.LastSequence, TimestampMS: tx.now(), Summary: map[string]string{}, SchemaID: tx.Meta.CurrentSchemaID}
	total := func(key string) int64 { return 0 }
	if base != nil {
		s.Parent = &base.ID
		for k, v := range base.Summary {
			if strings.HasPrefix(k, inherited) {
				s.Summary[k] = v
			}
		}
		total = func(key string) int64 { n, _ := strconv.ParseInt(base.Summary[key], 10, 64); return n }
	}
	maps.Copy(s.Summary, extra)
	s.Summary["operation"] = op
	count := func(files []DataFile) (n, rows, size int64) {
		for _, f := range files {
			n, rows, size = n+1, rows+f.Rows, size+f.Size
		}
		return
	}
	set := func(key string, v int64) { s.Summary[key] = strconv.FormatInt(v, 10) }
	files, rows, size := count(plus)
	goneFiles, goneRows, goneSize := count(minus)
	set("added-data-files", files)
	set("added-records", rows)
	set("added-files-size", size)
	if len(minus) > 0 {
		set("deleted-data-files", goneFiles)
		set("deleted-records", goneRows)
		set("removed-files-size", goneSize)
	}
	set("total-data-files", total("total-data-files")+files-goneFiles)
	set("total-records", total("total-records")+rows-goneRows)
	set("total-files-size", total("total-files-size")+size-goneSize)

	b, err := encodeManifestList(list, s)
	if err != nil {
		return err
	}
	key := fmt.Sprintf("%smetadata/snap-%d-%s.avro", tx.t.prefix, id, uuid.NewString())
	if err := tx.put(key, b); err != nil {
		return err
	}
	s.ManifestList = tx.t.uri(key)
	tx.t.cacheList(s.ManifestList, list)
	tx.Meta.Snapshots = append(tx.Meta.Snapshots, s)
	tx.Meta.SnapshotLog = append(tx.Meta.SnapshotLog, snapshotLog{id, s.TimestampMS})
	tx.Meta.CurrentSnapshotID = &s.ID
	tx.Meta.Refs["main"] = ref{id, "branch"}
	return nil
}

// now never goes back, even when the clocks of two pods disagree: readers
// refuse a table whose history is out of order.
func (tx *Tx) now() int64 { return max(time.Now().UnixMilli(), tx.base.meta.LastUpdatedMS+1) }

// publish writes the metadata file and moves the pointer to it. The name of
// the file is returned with an error whose outcome is not known.
func (tx *Tx) publish() (file, etag string, err error) {
	t, m := tx.t, tx.Meta
	m.LastUpdatedMS = tx.now()
	m.MetadataLog = append(m.MetadataLog, metadataLog{t.uri(t.metadataKey(tx.base.file)), tx.base.meta.LastUpdatedMS})
	for len(m.MetadataLog) > keepMetadata {
		tx.removed = append(tx.removed, t.key(m.MetadataLog[0].File))
		m.MetadataLog = m.MetadataLog[1:]
	}
	file = fmt.Sprintf("%05d-%s", versionOf(tx.base.file)+1, uuid.NewString())
	tx.written = append(tx.written, t.metadataKey(file))
	if err := t.putMetadata(tx.ctx, file, m); err != nil {
		return "", "", err // the pointer was not touched
	}
	etag, err = t.c.S3.Put(tx.ctx, t.c.Bucket, t.prefix+pointer, []byte(file), s3.Condition{ETag: tx.base.etag})
	return file, etag, err
}

// discard removes what a losing attempt wrote. Failing to do so only leaves
// files that nobody references.
func (tx *Tx) discard() { tx.t.remove(tx.ctx, tx.written) }

// clean removes files that the published version stopped needing.
func (tx *Tx) clean() { tx.t.remove(tx.ctx, tx.removed) }

func (t *Table) remove(ctx context.Context, keys []string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	for _, k := range keys {
		_ = t.c.S3.Delete(ctx, t.c.Bucket, k)
	}
}

// FileWriter writes one data file, streaming it to the store.
type FileWriter struct {
	*parquet.Writer
	Schema Schema // Values[i] is the column Schema.Fields[i]

	t         *Table
	key       string
	partition []any
	upload    *s3.Upload
}

// NewFile starts a data file with the current columns. It belongs to no
// snapshot until a transaction adds it.
func (t *Table) NewFile(ctx context.Context, partition []any, groupBytes int) (*FileWriter, error) {
	m := t.Metadata()
	path := ""
	for i, f := range m.Spec().Fields {
		path += f.Name + "=" + partitionText(partition[i]) + "/"
	}
	key := t.prefix + "data/" + path + uuid.NewString() + ".parquet"
	up := t.c.S3.Create(ctx, t.c.Bucket, key)
	w, err := parquet.NewWriter(up, m.Schema().Columns(), groupBytes)
	if err != nil {
		return nil, err
	}
	return &FileWriter{Writer: w, Schema: m.Schema(), t: t, key: key, partition: partition, upload: up}, nil
}

// Finish uploads the file and describes it.
func (w *FileWriter) Finish() (DataFile, error) {
	info, err := w.Close()
	if err != nil {
		w.upload.Abort()
		return DataFile{}, err
	}
	if err := w.upload.Close(); err != nil {
		return DataFile{}, err
	}
	return newDataFile(w.t.uri(w.key), w.partition, info), nil
}

// Abort gives up on a file.
func (w *FileWriter) Abort() { w.upload.Abort() }

// Import describes a Parquet file written by someone else inside the table's
// folder. Its columns must carry the field ids of the schema.
func (t *Table) Import(ctx context.Context, schema Schema, uri string, partition []any) (DataFile, error) {
	f, err := t.Open(ctx, uri)
	if err != nil {
		return DataFile{}, err
	}
	for _, c := range f.Columns {
		i := slices.IndexFunc(schema.Fields, func(x Field) bool { return x.ID == c.ID })
		if i < 0 || schema.Fields[i].Type != c.Type {
			return DataFile{}, fmt.Errorf("%s: column %s (id %d, %s) does not match the table", uri, c.Name, c.ID, c.Type)
		}
	}
	return newDataFile(uri, partition, f.Info), nil
}

// Open reads the footer of a data file. The rest is fetched on demand.
func (t *Table) Open(ctx context.Context, uri string) (*parquet.File, error) {
	key := t.key(uri)
	info, err := t.c.S3.Head(ctx, t.c.Bucket, key)
	if err != nil {
		return nil, err
	}
	return parquet.Open(func(off, n int64) ([]byte, error) { return t.c.S3.GetRange(ctx, t.c.Bucket, key, off, n) }, info.Size)
}

// RemoveFiles deletes data files that no snapshot references, such as the
// result of work that was given up.
func (t *Table) RemoveFiles(ctx context.Context, files []DataFile) {
	keys := make([]string, len(files))
	for i, f := range files {
		keys[i] = t.key(f.Path)
	}
	t.remove(ctx, keys)
}
