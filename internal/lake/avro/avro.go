// Package avro reads and writes Avro object container files, for Iceberg
// manifests. It covers the types those files use and nothing else, which is
// what keeps a 90 MiB dependency out of the browser.
//
// Values are plain Go: Record for records, []any for arrays, int64 for int and
// long, and nil for null.
package avro

import (
	"bytes"
	"compress/flate"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
)

// Record holds the fields of a record by name.
type Record = map[string]any

var magic = []byte("Obj\x01")

const (
	schemaKey = "avro.schema"
	codecKey  = "avro.codec"
	// blockSize is when a block is closed. Small blocks keep memory flat.
	blockSize = 64 << 10
)

type schema struct {
	kind    string
	fields  []field  // record
	items   *schema  // array and map
	options []schema // union
	size    int      // fixed
}

type field struct {
	Name string
	Type schema
}

func (s *schema) UnmarshalJSON(b []byte) error {
	if len(b) == 0 {
		return errors.New("avro type is missing")
	}
	switch b[0] {
	case '"':
		return json.Unmarshal(b, &s.kind)
	case '[':
		s.kind = "union"
		return json.Unmarshal(b, &s.options)
	}
	var obj struct {
		Type   json.RawMessage
		Fields []field
		Items  *schema
		Values *schema
		Size   int
	}
	if err := json.Unmarshal(b, &obj); err != nil {
		return err
	}
	// {"type": "long", "logicalType": "..."} and {"type": {...}} wrap a type.
	if err := s.UnmarshalJSON(obj.Type); err != nil {
		return err
	}
	switch s.kind {
	case "record":
		s.fields = obj.Fields
	case "array":
		s.items = obj.Items
	case "map":
		s.items = obj.Values
	case "fixed":
		s.size = obj.Size
	}
	if (s.kind == "array" || s.kind == "map") && s.items == nil {
		return errors.New("avro " + s.kind + " without a type for its items")
	}
	return nil
}

// Marshal writes a file with the records. meta goes in the file header.
func Marshal(schemaJSON string, meta map[string]string, records []Record) ([]byte, error) {
	var s schema
	if err := json.Unmarshal([]byte(schemaJSON), &s); err != nil {
		return nil, fmt.Errorf("avro schema: %w", err)
	}
	head := maps.Clone(meta)
	if head == nil {
		head = map[string]string{}
	}
	head[schemaKey], head[codecKey] = schemaJSON, "deflate"
	var sync [16]byte
	_, _ = rand.Read(sync[:])

	out := bytes.Clone(magic)
	out = binary.AppendVarint(out, int64(len(head)))
	for _, k := range slices.Sorted(maps.Keys(head)) {
		out = appendBytes(out, k)
		out = appendBytes(out, head[k])
	}
	out = append(out, 0)
	out = append(out, sync[:]...)

	var block []byte
	count := 0
	flush := func() error {
		if count == 0 {
			return nil
		}
		var z bytes.Buffer
		w, err := flate.NewWriter(&z, flate.BestSpeed)
		if err != nil {
			return err
		}
		if _, err := w.Write(block); err != nil {
			return err
		}
		if err := w.Close(); err != nil {
			return err
		}
		out = binary.AppendVarint(out, int64(count))
		out = appendBytes(out, z.Bytes())
		out = append(out, sync[:]...)
		block, count = block[:0], 0
		return nil
	}
	for i, r := range records {
		var err error
		if block, err = appendValue(block, &s, r); err != nil {
			return nil, fmt.Errorf("record %d: %w", i, err)
		}
		if count++; len(block) >= blockSize {
			if err := flush(); err != nil {
				return nil, err
			}
		}
	}
	return out, flush()
}

func appendBytes[T string | []byte](b []byte, v T) []byte {
	return append(binary.AppendVarint(b, int64(len(v))), v...)
}

func appendValue(b []byte, s *schema, v any) ([]byte, error) {
	switch s.kind {
	case "null":
		if v == nil {
			return b, nil
		}
	case "boolean":
		if x, ok := v.(bool); ok {
			if x {
				return append(b, 1), nil
			}
			return append(b, 0), nil
		}
	case "int", "long":
		switch x := v.(type) {
		case int64:
			return binary.AppendVarint(b, x), nil
		case int:
			return binary.AppendVarint(b, int64(x)), nil
		}
	case "float":
		if x, ok := v.(float64); ok {
			return binary.LittleEndian.AppendUint32(b, math.Float32bits(float32(x))), nil
		}
	case "double":
		if x, ok := v.(float64); ok {
			return binary.LittleEndian.AppendUint64(b, math.Float64bits(x)), nil
		}
	case "string":
		if x, ok := v.(string); ok {
			return appendBytes(b, x), nil
		}
	case "bytes":
		if x, ok := v.([]byte); ok {
			return appendBytes(b, x), nil
		}
	case "union":
		for i := range s.options {
			if (s.options[i].kind == "null") == (v == nil) {
				return appendValue(binary.AppendVarint(b, int64(i)), &s.options[i], v)
			}
		}
	case "array":
		if x, ok := v.([]any); ok {
			var err error
			if len(x) > 0 {
				b = binary.AppendVarint(b, int64(len(x)))
			}
			for _, item := range x {
				if b, err = appendValue(b, s.items, item); err != nil {
					return nil, err
				}
			}
			return append(b, 0), nil
		}
	case "record":
		if x, ok := v.(Record); ok {
			var err error
			for i := range s.fields {
				f := &s.fields[i]
				if b, err = appendValue(b, &f.Type, x[f.Name]); err != nil {
					return nil, fmt.Errorf("%s: %w", f.Name, err)
				}
			}
			return b, nil
		}
	}
	return nil, fmt.Errorf("cannot write %T as avro %s", v, s.kind)
}

// Unmarshal reads a whole file. The schema comes from the file itself, so
// files written by other tools and older versions work.
func Unmarshal(data []byte) (meta map[string]string, records []Record, err error) {
	defer func() {
		// decoder panics with a decodeError; anything else is a bug of ours.
		if r := recover(); r != nil {
			de, ok := r.(decodeError)
			if !ok {
				panic(r)
			}
			err = de.error
		}
	}()
	rest, ok := bytes.CutPrefix(data, magic)
	if !ok {
		return nil, nil, errors.New("not an avro file")
	}
	d := &decoder{rest}
	meta = map[string]string{}
	d.blocks(func() { k := string(d.bytes()); meta[k] = string(d.bytes()) })
	sync := d.take(16)
	var s schema
	if err := json.Unmarshal([]byte(meta[schemaKey]), &s); err != nil {
		return nil, nil, fmt.Errorf("avro schema: %w", err)
	}
	for len(d.b) > 0 {
		n := d.long()
		body := d.bytes()
		if !bytes.Equal(d.take(16), sync) {
			return nil, nil, errors.New("avro block does not end with the sync marker")
		}
		switch codec := meta[codecKey]; codec {
		case "", "null":
		case "deflate":
			if body, err = io.ReadAll(flate.NewReader(bytes.NewReader(body))); err != nil {
				return nil, nil, fmt.Errorf("avro block: %w", err)
			}
		default:
			return nil, nil, fmt.Errorf("avro codec %s is not supported", codec)
		}
		block := &decoder{body}
		for range n {
			r, ok := block.value(&s).(Record)
			if !ok {
				return nil, nil, errors.New("the avro file does not hold records")
			}
			records = append(records, r)
		}
	}
	return meta, records, nil
}

type decodeError struct{ error }

type decoder struct{ b []byte }

func (d *decoder) take(n int64) []byte {
	if n < 0 || n > int64(len(d.b)) {
		panic(decodeError{io.ErrUnexpectedEOF})
	}
	v := d.b[:n:n]
	d.b = d.b[n:]
	return v
}

func (d *decoder) long() int64 {
	v, n := binary.Varint(d.b)
	if n <= 0 {
		panic(decodeError{io.ErrUnexpectedEOF})
	}
	d.b = d.b[n:]
	return v
}

func (d *decoder) bytes() []byte { return d.take(d.long()) }

// blocks walks the items of an array or map. A negative count means that the
// size of the block in bytes comes next.
func (d *decoder) blocks(item func()) {
	for {
		n := d.long()
		if n == 0 {
			return
		}
		if n < 0 {
			n = -n
			d.long()
		}
		for range n {
			item()
		}
	}
}

func (d *decoder) value(s *schema) any {
	switch s.kind {
	case "null":
		return nil
	case "boolean":
		return d.take(1)[0] != 0
	case "int", "long":
		return d.long()
	case "float":
		return float64(math.Float32frombits(binary.LittleEndian.Uint32(d.take(4))))
	case "double":
		return math.Float64frombits(binary.LittleEndian.Uint64(d.take(8)))
	case "string":
		return string(d.bytes())
	case "bytes":
		return bytes.Clone(d.bytes())
	case "fixed":
		return bytes.Clone(d.take(int64(s.size)))
	case "union":
		i := d.long()
		if i < 0 || i >= int64(len(s.options)) {
			panic(decodeError{errors.New("avro union index out of range")})
		}
		return d.value(&s.options[i])
	case "array":
		list := []any{}
		d.blocks(func() { list = append(list, d.value(s.items)) })
		return list
	case "map":
		m := Record{}
		d.blocks(func() { k := string(d.bytes()); m[k] = d.value(s.items) })
		return m
	case "record":
		r := make(Record, len(s.fields))
		for i := range s.fields {
			r[s.fields[i].Name] = d.value(&s.fields[i].Type)
		}
		return r
	}
	panic(decodeError{fmt.Errorf("avro type %s is not supported", s.kind)})
}
