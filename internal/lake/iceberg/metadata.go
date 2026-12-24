// Package iceberg implements the part of the Apache Iceberg v2 table format
// that the lake needs: appends, replaced files, schema evolution, partitions by
// day, snapshot expiry, and commits that survive concurrent writers.
//
// The catalog is one small object per table, metadata/version-hint.text, which
// names the current metadata file. It only changes with a conditional PUT, so
// two writers that start from the same version cannot both win. PyIceberg and
// DuckDB open a table by its location, because they know that file name.
package iceberg

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/kevinbds/nivek-payments-cluster/internal/lake/parquet"
)

// Field is a column of a table.
type Field struct {
	ID       int          `json:"id"`
	Name     string       `json:"name"`
	Required bool         `json:"required"`
	Type     parquet.Type `json:"type"`
	Doc      string       `json:"doc,omitempty"`
}

// Schema is one version of the columns. IDs are never reused.
type Schema struct {
	Type   string  `json:"type"`
	ID     int     `json:"schema-id"`
	Fields []Field `json:"fields"`
}

// Lookup finds a column by name.
func (s Schema) Lookup(name string) (Field, bool) {
	i := slices.IndexFunc(s.Fields, func(f Field) bool { return f.Name == name })
	if i < 0 {
		return Field{}, false
	}
	return s.Fields[i], true
}

// Columns is the schema as Parquet sees it.
func (s Schema) Columns() []parquet.Column {
	out := make([]parquet.Column, len(s.Fields))
	for i, f := range s.Fields {
		out[i] = parquet.Column{ID: f.ID, Name: f.Name, Type: f.Type}
	}
	return out
}

// Transforms of partition fields.
const (
	Identity = "identity"
	Day      = "day"
)

// PartitionField derives a partition value from a column.
type PartitionField struct {
	SourceID  int    `json:"source-id"`
	ID        int    `json:"field-id"`
	Name      string `json:"name"`
	Transform string `json:"transform"`
}

// Spec is how a table is partitioned. Queries never mention it.
type Spec struct {
	ID     int              `json:"spec-id"`
	Fields []PartitionField `json:"fields"`
}

// Snapshot is one published version of the data.
type Snapshot struct {
	ID           int64             `json:"snapshot-id"`
	Parent       *int64            `json:"parent-snapshot-id,omitempty"`
	Sequence     int64             `json:"sequence-number"`
	TimestampMS  int64             `json:"timestamp-ms"`
	ManifestList string            `json:"manifest-list"`
	Summary      map[string]string `json:"summary"`
	SchemaID     int               `json:"schema-id"`
}

type ref struct {
	SnapshotID int64  `json:"snapshot-id"`
	Type       string `json:"type"`
}

type snapshotLog struct {
	SnapshotID  int64 `json:"snapshot-id"`
	TimestampMS int64 `json:"timestamp-ms"`
}

type metadataLog struct {
	File        string `json:"metadata-file"`
	TimestampMS int64  `json:"timestamp-ms"`
}

type sortOrder struct {
	ID     int   `json:"order-id"`
	Fields []any `json:"fields"`
}

// Metadata is the content of a metadata file. Treat it as immutable.
type Metadata struct {
	FormatVersion     int               `json:"format-version"`
	UUID              string            `json:"table-uuid"`
	Location          string            `json:"location"`
	LastSequence      int64             `json:"last-sequence-number"`
	LastUpdatedMS     int64             `json:"last-updated-ms"`
	LastColumnID      int               `json:"last-column-id"`
	CurrentSchemaID   int               `json:"current-schema-id"`
	Schemas           []Schema          `json:"schemas"`
	DefaultSpecID     int               `json:"default-spec-id"`
	Specs             []Spec            `json:"partition-specs"`
	LastPartitionID   int               `json:"last-partition-id"`
	DefaultSortOrder  int               `json:"default-sort-order-id"`
	SortOrders        []sortOrder       `json:"sort-orders"`
	Properties        map[string]string `json:"properties"`
	CurrentSnapshotID *int64            `json:"current-snapshot-id,omitempty"`
	Refs              map[string]ref    `json:"refs"`
	Snapshots         []Snapshot        `json:"snapshots"`
	SnapshotLog       []snapshotLog     `json:"snapshot-log"`
	MetadataLog       []metadataLog     `json:"metadata-log"`
}

// Schema returns the current columns.
func (m *Metadata) Schema() Schema {
	return m.Schemas[slices.IndexFunc(m.Schemas, func(s Schema) bool { return s.ID == m.CurrentSchemaID })]
}

// Spec returns the current partitioning.
func (m *Metadata) Spec() Spec {
	return m.Specs[slices.IndexFunc(m.Specs, func(s Spec) bool { return s.ID == m.DefaultSpecID })]
}

// Current returns the current snapshot, or nil for an empty table.
func (m *Metadata) Current() *Snapshot {
	if m.CurrentSnapshotID == nil {
		return nil
	}
	return m.Snapshot(*m.CurrentSnapshotID)
}

// Snapshot finds a snapshot that was not expired.
func (m *Metadata) Snapshot(id int64) *Snapshot {
	for i := range m.Snapshots {
		if m.Snapshots[i].ID == id {
			return &m.Snapshots[i]
		}
	}
	return nil
}

// clone copies everything that a transaction may change.
func (m *Metadata) clone() *Metadata {
	c := *m
	c.Schemas = slices.Clone(m.Schemas)
	c.Snapshots = slices.Clone(m.Snapshots)
	c.SnapshotLog = slices.Clone(m.SnapshotLog)
	c.MetadataLog = slices.Clone(m.MetadataLog)
	c.Properties = make(map[string]string, len(m.Properties))
	for k, v := range m.Properties {
		c.Properties[k] = v
	}
	c.Refs = map[string]ref{}
	for k, v := range m.Refs {
		c.Refs[k] = v
	}
	return &c
}

const microsPerDay = 24 * 60 * 60 * 1_000_000

// DayOf is the day transform of a timestamp in microseconds.
func DayOf(micros int64) int64 {
	d := micros / microsPerDay
	if micros%microsPerDay < 0 {
		d--
	}
	return d
}

// partitionText is the value as it shows up in file paths.
func partitionText(v any) string {
	switch x := v.(type) {
	case nil:
		return "null"
	case int64:
		return time.Unix(x*24*60*60, 0).UTC().Format(time.DateOnly)
	}
	return fmt.Sprint(v)
}

// maxText is how many characters of a text go into the bounds of a manifest.
const maxText = 16

// bound serializes a minimum or maximum the way Iceberg wants. Texts are cut:
// a cut maximum needs its last character raised to remain a maximum.
func bound(t parquet.Type, v any, upper bool) []byte {
	switch x := v.(type) {
	case bool:
		if x {
			return []byte{1}
		}
		return []byte{0}
	case int64:
		if t == parquet.Int || t == parquet.Date {
			return binary.LittleEndian.AppendUint32(nil, uint32(x))
		}
		return binary.LittleEndian.AppendUint64(nil, uint64(x))
	case float64:
		if t == parquet.Float {
			return binary.LittleEndian.AppendUint32(nil, math.Float32bits(float32(x)))
		}
		return binary.LittleEndian.AppendUint64(nil, math.Float64bits(x))
	case []byte:
		if !utf8.Valid(x) {
			return nil
		}
		if x == nil {
			x = []byte{}
		}
		r := []rune(string(x[:min(len(x), 4*maxText+4)]))
		if len(r) <= maxText {
			return x
		}
		r = r[:maxText]
		if !upper {
			return []byte(string(r))
		}
		for i := len(r) - 1; i >= 0; i-- {
			if next := r[i] + 1; next != 0xD800 && next <= utf8.MaxRune {
				r[i] = next
				return []byte(string(r[:i+1]))
			}
		}
	}
	return nil
}

func versionOf(name string) int {
	if len(name) < 5 {
		return 0
	}
	n := 0
	for n < len(name) && name[n] != '-' {
		n++
	}
	v, _ := strconv.Atoi(name[:n])
	return v
}
