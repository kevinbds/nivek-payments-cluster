package iceberg

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/kevinbds/nivek-payments-cluster/internal/lake/avro"
	"github.com/kevinbds/nivek-payments-cluster/internal/lake/parquet"
)

// DataFile is one Parquet file of a table, with the statistics that let
// readers skip it.
type DataFile struct {
	Path      string
	Partition []any // one value per field of the spec: nil, int64 (days) or string
	Rows      int64
	Size      int64

	columnSizes, valueCounts, nullCounts map[int]int64
	lower, upper                         map[int][]byte
	splits                               []int64

	snapshot, sequence, fileSequence int64
}

func newDataFile(path string, partition []any, info parquet.Info) DataFile {
	f := DataFile{Path: path, Partition: partition, Rows: info.Rows, Size: info.Size, splits: info.RowGroups,
		columnSizes: map[int]int64{}, valueCounts: map[int]int64{}, nullCounts: map[int]int64{}, lower: map[int][]byte{}, upper: map[int][]byte{}}
	for _, c := range info.Columns {
		f.columnSizes[c.ID], f.valueCounts[c.ID], f.nullCounts[c.ID] = c.Bytes, c.Values, c.Nulls
		if low := bound(c.Type, c.Min, false); low != nil {
			f.lower[c.ID] = low
		}
		if high := bound(c.Type, c.Max, true); high != nil {
			f.upper[c.ID] = high
		}
	}
	return f
}

// Status of a file in a manifest.
const (
	existing = 0
	added    = 1
	deleted  = 2
)

type entry struct {
	status int64
	file   DataFile
}

// manifest is a file that lists data files, as described by a manifest list.
type manifest struct {
	path                                string
	length, spec, sequence, minSequence int64
	snapshot                            int64
	files, rows                         [3]int64 // by status
	partitions                          []any
	hasLive                             bool
}

const dataFileSchema = `{"type":"record","name":"r2","fields":[
{"name":"content","type":"int","field-id":134},
{"name":"file_path","type":"string","field-id":100},
{"name":"file_format","type":"string","field-id":101},
{"name":"partition","type":%s,"field-id":102},
{"name":"record_count","type":"long","field-id":103},
{"name":"file_size_in_bytes","type":"long","field-id":104},
{"name":"column_sizes","type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k117_v118","fields":[{"name":"key","type":"int","field-id":117},{"name":"value","type":"long","field-id":118}]}}],"default":null,"field-id":108},
{"name":"value_counts","type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k119_v120","fields":[{"name":"key","type":"int","field-id":119},{"name":"value","type":"long","field-id":120}]}}],"default":null,"field-id":109},
{"name":"null_value_counts","type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k121_v122","fields":[{"name":"key","type":"int","field-id":121},{"name":"value","type":"long","field-id":122}]}}],"default":null,"field-id":110},
{"name":"lower_bounds","type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k126_v127","fields":[{"name":"key","type":"int","field-id":126},{"name":"value","type":"bytes","field-id":127}]}}],"default":null,"field-id":125},
{"name":"upper_bounds","type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k129_v130","fields":[{"name":"key","type":"int","field-id":129},{"name":"value","type":"bytes","field-id":130}]}}],"default":null,"field-id":128},
{"name":"split_offsets","type":["null",{"type":"array","items":"long","element-id":133}],"default":null,"field-id":132},
{"name":"sort_order_id","type":["null","int"],"default":null,"field-id":140}]}`

const manifestSchema = `{"type":"record","name":"manifest_entry","fields":[
{"name":"status","type":"int","field-id":0},
{"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1},
{"name":"sequence_number","type":["null","long"],"default":null,"field-id":3},
{"name":"file_sequence_number","type":["null","long"],"default":null,"field-id":4},
{"name":"data_file","type":%s,"field-id":2}]}`

const manifestListSchema = `{"type":"record","name":"manifest_file","fields":[
{"name":"manifest_path","type":"string","field-id":500},
{"name":"manifest_length","type":"long","field-id":501},
{"name":"partition_spec_id","type":"int","field-id":502},
{"name":"content","type":"int","field-id":517},
{"name":"sequence_number","type":"long","field-id":515},
{"name":"min_sequence_number","type":"long","field-id":516},
{"name":"added_snapshot_id","type":"long","field-id":503},
{"name":"added_files_count","type":"int","field-id":504},
{"name":"existing_files_count","type":"int","field-id":505},
{"name":"deleted_files_count","type":"int","field-id":506},
{"name":"added_rows_count","type":"long","field-id":512},
{"name":"existing_rows_count","type":"long","field-id":513},
{"name":"deleted_rows_count","type":"long","field-id":514},
{"name":"partitions","type":["null",{"type":"array","element-id":508,"items":{"type":"record","name":"r508","fields":[
 {"name":"contains_null","type":"boolean","field-id":509},{"name":"contains_nan","type":["null","boolean"],"default":null,"field-id":518},
 {"name":"lower_bound","type":["null","bytes"],"default":null,"field-id":510},{"name":"upper_bound","type":["null","bytes"],"default":null,"field-id":511}]}}],"default":null,"field-id":507}]}`

// partitionType is the type of a partition value: days are dates, and an
// identity keeps the type of the column.
func partitionType(f PartitionField, s Schema) parquet.Type {
	if f.Transform == Day {
		return parquet.Date
	}
	for _, c := range s.Fields {
		if c.ID == f.SourceID {
			return c.Type
		}
	}
	return parquet.String
}

func partitionSchema(spec Spec, s Schema) (string, error) {
	type field struct {
		Name    string `json:"name"`
		Type    any    `json:"type"`
		Default any    `json:"default"`
		ID      int    `json:"field-id"`
	}
	fields := []field{}
	for _, f := range spec.Fields {
		var t any
		switch partitionType(f, s) {
		case parquet.Date:
			t = map[string]string{"type": "int", "logicalType": "date"}
		case parquet.String:
			t = "string"
		default:
			return "", fmt.Errorf("partition field %s: type %s is not supported", f.Name, partitionType(f, s))
		}
		fields = append(fields, field{f.Name, []any{"null", t}, nil, f.ID})
	}
	b, err := json.Marshal(map[string]any{"type": "record", "name": "r102", "fields": fields})
	return string(b), err
}

func pairs[V any](m map[int]V) any {
	list := make([]any, 0, len(m))
	for k, v := range m {
		var x any = v
		list = append(list, avro.Record{"key": int64(k), "value": x})
	}
	return list
}

func unpairs[V any](v any) map[int]V {
	list, _ := v.([]any)
	m := make(map[int]V, len(list))
	for _, item := range list {
		r, _ := item.(avro.Record)
		k, _ := r["key"].(int64)
		if x, ok := r["value"].(V); ok {
			m[int(k)] = x
		}
	}
	return m
}

// manifestWriter builds one manifest and its line in the manifest list.
type manifestWriter struct {
	avro  *avro.Writer
	spec  Spec
	m     manifest
	parts []summary // one per partition field
}

func newManifestWriter(spec Spec, s Schema, snapshot, sequence int64) (*manifestWriter, error) {
	part, err := partitionSchema(spec, s)
	if err != nil {
		return nil, err
	}
	schemaJSON, err := json.Marshal(s)
	if err != nil {
		return nil, err
	}
	specJSON, err := json.Marshal(spec.Fields)
	if err != nil {
		return nil, err
	}
	out, err := avro.NewWriter(fmt.Sprintf(manifestSchema, fmt.Sprintf(dataFileSchema, part)), map[string]string{
		"schema": string(schemaJSON), "schema-id": strconv.Itoa(s.ID), "partition-spec": string(specJSON), "partition-spec-id": strconv.Itoa(spec.ID),
		"format-version": "2", "content": "data"})
	return &manifestWriter{avro: out, spec: spec, parts: make([]summary, len(spec.Fields)),
		m: manifest{spec: int64(spec.ID), sequence: sequence, minSequence: sequence, snapshot: snapshot}}, err
}

func (w *manifestWriter) add(e entry) error {
	f, m := e.file, &w.m
	partition := avro.Record{}
	for k, field := range w.spec.Fields {
		partition[field.Name] = f.Partition[k]
		w.parts[k].add(f.Partition[k])
	}
	splits := make([]any, len(f.splits))
	for k, x := range f.splits {
		splits[k] = x
	}
	r := avro.Record{"status": e.status, "snapshot_id": m.snapshot, "sequence_number": nil, "file_sequence_number": nil,
		"data_file": avro.Record{"content": int64(0), "file_path": f.Path, "file_format": "PARQUET", "partition": partition, "record_count": f.Rows,
			"file_size_in_bytes": f.Size, "column_sizes": pairs(f.columnSizes), "value_counts": pairs(f.valueCounts), "null_value_counts": pairs(f.nullCounts),
			"lower_bounds": pairs(f.lower), "upper_bounds": pairs(f.upper), "split_offsets": splits, "sort_order_id": int64(0)}}
	if e.status != added {
		// A new file inherits its numbers from the manifest list, which lets
		// a manifest be reused when a commit is retried. Others state them.
		r["sequence_number"], r["file_sequence_number"] = f.sequence, f.fileSequence
		if e.status == existing {
			r["snapshot_id"] = f.snapshot
		}
		m.minSequence = min(m.minSequence, f.sequence)
	}
	m.files[e.status]++
	m.rows[e.status] += f.Rows
	return w.avro.Append(r)
}

func (w *manifestWriter) close() ([]byte, manifest, error) {
	b, err := w.avro.Close()
	w.m.length = int64(len(b))
	w.m.hasLive = w.m.files[added]+w.m.files[existing] > 0
	for _, p := range w.parts {
		w.m.partitions = append(w.m.partitions, p.record())
	}
	return b, w.m, err
}

// summary is the range of one partition field, so readers can skip the whole
// manifest.
type summary struct {
	hasNull   bool
	low, high any
}

func (s *summary) add(v any) {
	switch v := v.(type) {
	case nil:
		s.hasNull = true
	case int64:
		if s.low == nil {
			s.low, s.high = v, v
		}
		s.low, s.high = min(s.low.(int64), v), max(s.high.(int64), v)
	case string:
		if s.low == nil {
			s.low, s.high = v, v
		}
		s.low, s.high = min(s.low.(string), v), max(s.high.(string), v)
	}
}

func (s summary) record() avro.Record {
	serialize := func(v any) any {
		switch x := v.(type) {
		case int64:
			return bound(parquet.Date, x, false)
		case string:
			return []byte(x)
		}
		return nil
	}
	return avro.Record{"contains_null": s.hasNull, "contains_nan": false, "lower_bound": serialize(s.low), "upper_bound": serialize(s.high)}
}

// decodeManifest calls f with each entry of a manifest, removed files included.
func decodeManifest(b []byte, m manifest, spec Spec, f func(entry) error) error {
	var count [3]int64
	if _, err := avro.Unmarshal(b, func(r avro.Record) error {
		e, err := decodeEntry(r, m, spec)
		if err != nil {
			return err
		}
		count[e.status]++
		return f(e)
	}); err != nil {
		return err
	}
	if count != m.files {
		// Whoever copied these entries would drop files from the table.
		return fmt.Errorf("the manifest has %v entries by status, and its list says %v", count, m.files)
	}
	return nil
}

func decodeEntry(r avro.Record, m manifest, spec Spec) (entry, error) {
	d, ok := r["data_file"].(avro.Record)
	if !ok {
		return entry{}, errors.New("manifest entry without a data file")
	}
	e := entry{file: DataFile{columnSizes: unpairs[int64](d["column_sizes"]), valueCounts: unpairs[int64](d["value_counts"]), nullCounts: unpairs[int64](d["null_value_counts"]),
		lower: unpairs[[]byte](d["lower_bounds"]), upper: unpairs[[]byte](d["upper_bounds"]), snapshot: m.snapshot, sequence: m.sequence, fileSequence: m.sequence}}
	f := &e.file
	if e.status, ok = r["status"].(int64); !ok || e.status < existing || e.status > deleted {
		return entry{}, fmt.Errorf("manifest entry with the status %v", r["status"])
	}
	f.Path, _ = d["file_path"].(string)
	f.Rows, _ = d["record_count"].(int64)
	f.Size, _ = d["file_size_in_bytes"].(int64)
	if v, ok := r["snapshot_id"].(int64); ok {
		f.snapshot = v
	}
	if v, ok := r["sequence_number"].(int64); ok {
		f.sequence = v
	}
	if v, ok := r["file_sequence_number"].(int64); ok {
		f.fileSequence = v
	}
	splits, _ := d["split_offsets"].([]any)
	for _, x := range splits {
		v, _ := x.(int64)
		f.splits = append(f.splits, v)
	}
	partition, _ := d["partition"].(avro.Record)
	for _, field := range spec.Fields {
		f.Partition = append(f.Partition, partition[field.Name])
	}
	return e, nil
}

func encodeManifestList(list []manifest, s Snapshot) ([]byte, error) {
	records := make([]avro.Record, len(list))
	for i, m := range list {
		records[i] = avro.Record{"manifest_path": m.path, "manifest_length": m.length, "partition_spec_id": m.spec, "content": int64(0),
			"sequence_number": m.sequence, "min_sequence_number": m.minSequence, "added_snapshot_id": m.snapshot,
			"added_files_count": m.files[added], "existing_files_count": m.files[existing], "deleted_files_count": m.files[deleted],
			"added_rows_count": m.rows[added], "existing_rows_count": m.rows[existing], "deleted_rows_count": m.rows[deleted], "partitions": m.partitions}
	}
	parent := "null"
	if s.Parent != nil {
		parent = strconv.FormatInt(*s.Parent, 10)
	}
	return avro.Marshal(manifestListSchema, map[string]string{"snapshot-id": strconv.FormatInt(s.ID, 10), "parent-snapshot-id": parent,
		"sequence-number": strconv.FormatInt(s.Sequence, 10), "format-version": "2"}, records)
}

func decodeManifestList(b []byte) (list []manifest, err error) {
	_, err = avro.Unmarshal(b, func(r avro.Record) error {
		n := func(k string) int64 { v, _ := r[k].(int64); return v }
		if n("content") != 0 {
			return errors.New("tables with delete files are not supported")
		}
		m := manifest{length: n("manifest_length"), spec: n("partition_spec_id"), sequence: n("sequence_number"), minSequence: n("min_sequence_number"), snapshot: n("added_snapshot_id"),
			files: [3]int64{existing: n("existing_files_count"), added: n("added_files_count"), deleted: n("deleted_files_count")},
			rows:  [3]int64{existing: n("existing_rows_count"), added: n("added_rows_count"), deleted: n("deleted_rows_count")}}
		m.path, _ = r["manifest_path"].(string)
		m.partitions, _ = r["partitions"].([]any)
		m.hasLive = m.files[added]+m.files[existing] > 0
		list = append(list, m)
		return nil
	})
	return list, err
}
