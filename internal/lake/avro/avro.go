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
	// maxBlock is the largest block that a reader inflates. Every writer closes
	// its blocks long before that.
	maxBlock = 16 << 20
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

// Writer builds a file in memory, one record at a time, so the records do not
// have to exist all at once.
type Writer struct {
	schema schema
	sync   [16]byte
	out    []byte // the header and the blocks that are closed
	block  []byte
	count  int // records in block
}

// NewWriter starts a file. meta goes in its header.
func NewWriter(schemaJSON string, meta map[string]string) (*Writer, error) {
	w := &Writer{}
	if err := json.Unmarshal([]byte(schemaJSON), &w.schema); err != nil {
		return nil, fmt.Errorf("avro schema: %w", err)
	}
	head := maps.Clone(meta)
	if head == nil {
		head = map[string]string{}
	}
	head[schemaKey], head[codecKey] = schemaJSON, "deflate"
	_, _ = rand.Read(w.sync[:])

	w.out = bytes.Clone(magic)
	w.out = binary.AppendVarint(w.out, int64(len(head)))
	for _, k := range slices.Sorted(maps.Keys(head)) {
		w.out = appendBytes(w.out, k)
		w.out = appendBytes(w.out, head[k])
	}
	w.out = append(w.out, 0)
	w.out = append(w.out, w.sync[:]...)
	return w, nil
}

// Append adds a record. After an error the file is of no use.
func (w *Writer) Append(r Record) error {
	b, err := appendValue(w.block, &w.schema, r)
	if err != nil {
		return err
	}
	w.block = b
	if w.count++; len(w.block) >= blockSize {
		return w.flush()
	}
	return nil
}

func (w *Writer) flush() error {
	if w.count == 0 {
		return nil
	}
	var body bytes.Buffer
	z, err := flate.NewWriter(&body, flate.BestSpeed)
	if err != nil {
		return err
	}
	if _, err := z.Write(w.block); err != nil {
		return err
	}
	if err := z.Close(); err != nil {
		return err
	}
	w.out = binary.AppendVarint(w.out, int64(w.count))
	w.out = appendBytes(w.out, body.Bytes())
	w.out = append(w.out, w.sync[:]...)
	w.block, w.count = w.block[:0], 0
	return nil
}

// Size is the length so far, without the block that is still open.
func (w *Writer) Size() int { return len(w.out) }

// Close returns the file.
func (w *Writer) Close() ([]byte, error) {
	err := w.flush()
	return w.out, err
}

// Marshal writes a file with the records. meta goes in the file header.
func Marshal(schemaJSON string, meta map[string]string, records []Record) ([]byte, error) {
	w, err := NewWriter(schemaJSON, meta)
	if err != nil {
		return nil, err
	}
	for i, r := range records {
		if err := w.Append(r); err != nil {
			return nil, fmt.Errorf("record %d: %w", i, err)
		}
	}
	return w.Close()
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

// Unmarshal calls f with each record of a file, and nothing else holds them.
// It ends with the first error of f. The schema comes from the file itself, so
// files written by other tools and older versions work.
func Unmarshal(data []byte, f func(Record) error) (meta map[string]string, err error) {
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
		return nil, errors.New("not an avro file")
	}
	d := &decoder{rest}
	meta = map[string]string{}
	d.blocks(func() { k := string(d.bytes()); meta[k] = string(d.bytes()) })
	sync := d.take(16)
	var s schema
	if err := json.Unmarshal([]byte(meta[schemaKey]), &s); err != nil {
		return nil, fmt.Errorf("avro schema: %w", err)
	}
	for len(d.b) > 0 {
		n := d.long()
		body := d.bytes()
		if !bytes.Equal(d.take(16), sync) {
			return nil, errors.New("avro block does not end with the sync marker")
		}
		switch codec := meta[codecKey]; codec {
		case "", "null":
		case "deflate":
			if body, err = io.ReadAll(io.LimitReader(flate.NewReader(bytes.NewReader(body)), maxBlock+1)); err != nil {
				return nil, fmt.Errorf("avro block: %w", err)
			}
			if len(body) > maxBlock {
				return nil, fmt.Errorf("avro block has more than %d bytes", maxBlock)
			}
		default:
			return nil, fmt.Errorf("avro codec %s is not supported", codec)
		}
		block := &decoder{body}
		for range block.count(n) {
			r, ok := block.value(&s).(Record)
			if !ok {
				return nil, errors.New("the avro file does not hold records")
			}
			if err := f(r); err != nil {
				return nil, err
			}
		}
		if len(block.b) > 0 {
			return nil, errors.New("avro block has more records than it says")
		}
	}
	return meta, nil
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

// count checks how many items the file says that come next. Whatever Iceberg
// stores takes at least one byte, so no more items than bytes can be left.
func (d *decoder) count(n int64) int64 {
	if n < 0 || n > int64(len(d.b)) {
		panic(decodeError{errors.New("avro count is out of range")})
	}
	return n
}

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
		for range d.count(n) {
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
