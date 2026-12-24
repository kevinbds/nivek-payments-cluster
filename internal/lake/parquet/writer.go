package parquet

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/klauspost/compress/zstd"
)

const (
	encPlain = 0
	encRLE   = 3
	encDelta = 5
	encDict  = 8

	codecNone   = 0
	codecSnappy = 1
	codecZstd   = 6

	pageRows   = 20_000
	maxDict    = 1 << 15
	maxBound   = 64 // longer texts get no min and max in the footer
	createdBy  = "nivek-payments-cluster"
	checkEvery = 256
)

// Writer builds one file. Memory is bounded by the row group being filled
// plus its compressed form.
type Writer struct {
	Values []*Values // one per column, filled by the caller

	w       io.Writer
	columns []Column
	limit   int
	rows    int // in the current group
	pending int // since the last size check
	groups  []group
	info    Info
	zstd    *zstd.Encoder
	err     error
}

type group struct {
	rows, start, size, raw int64
	chunks                 []chunk
}

type chunk struct {
	dict, data, size, raw int64 // offsets and sizes; dict is 0 without dictionary
	values, nulls         int64
	encoding              int64
	low, high             any
}

// DefaultRowGroup is the size in memory at which a row group is written.
const DefaultRowGroup = 16 << 20

// NewWriter starts a file. groupBytes of 0 means DefaultRowGroup.
func NewWriter(w io.Writer, columns []Column, groupBytes int) (*Writer, error) {
	if groupBytes == 0 {
		groupBytes = DefaultRowGroup
	}
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(1<<20), zstd.WithLowerEncoderMem(true))
	if err != nil {
		return nil, err
	}
	pw := &Writer{w: w, columns: columns, limit: groupBytes, zstd: enc}
	for _, c := range columns {
		if _, ok := physical[c.Type]; !ok {
			return nil, fmt.Errorf("column %s: type %s is not supported", c.Name, c.Type)
		}
		pw.Values = append(pw.Values, NewValues(c.Type))
		pw.info.Columns = append(pw.info.Columns, ColumnInfo{Column: c})
	}
	pw.write([]byte("PAR1"))
	return pw, pw.err
}

func (w *Writer) write(b []byte) {
	if w.err != nil {
		return
	}
	n, err := w.w.Write(b)
	w.info.Size += int64(n)
	w.err = err
}

// EndRows is called after n rows were appended to every column.
func (w *Writer) EndRows(n int) error {
	w.rows += n
	if w.pending += n; w.pending < checkEvery {
		return w.err
	}
	w.pending = 0
	size := 0
	for _, v := range w.Values {
		size += v.bytes()
	}
	if size >= w.limit {
		w.flush()
	}
	return w.err
}

// Size written so far.
func (w *Writer) Size() int64 { return w.info.Size }

// Rows added so far.
func (w *Writer) Rows() int64 { return w.info.Rows + int64(w.rows) }

func (w *Writer) flush() {
	if w.rows == 0 || w.err != nil {
		return
	}
	g := group{rows: int64(w.rows), start: w.info.Size}
	for i, v := range w.Values {
		if v.Rows() != w.rows {
			w.err = fmt.Errorf("column %s has %d rows, want %d", w.columns[i].Name, v.Rows(), w.rows)
			return
		}
		c := w.column(v)
		g.size += c.size
		g.raw += c.raw
		g.chunks = append(g.chunks, c)
		w.info.Columns[i].add(c.size, c.values, c.nulls, c.low, c.high)
		v.reset()
	}
	w.info.Rows += g.rows
	w.info.RowGroups = append(w.info.RowGroups, g.start)
	w.groups = append(w.groups, g)
	w.rows = 0
}

func (w *Writer) column(v *Values) chunk {
	c := chunk{values: int64(v.Rows()), nulls: int64(v.Rows() - v.count()), encoding: encPlain}
	c.low, c.high = v.bounds()
	start := w.info.Size
	var index []uint64
	width := 0 // in bits, of a dictionary index or of an integer
	switch v.Type {
	case Int, Long, Date, Timestamp, TimestampTZ:
		c.encoding, width = encDelta, 64
		if physical[v.Type] == 1 {
			width = 32
		}
	case String:
		var dict []byte
		var n int
		if dict, index, n = dictionary(v); index != nil {
			c.encoding, c.dict = encDict, start
			for 1<<width < n {
				width++
			}
			c.raw += w.page(2, int64(n), encPlain, dict)
		}
	}
	c.data = w.info.Size
	levels := make([]uint64, 0, min(pageRows, v.Rows()))
	at := 0
	for row := 0; row < v.Rows(); row += pageRows {
		page := v.Defined[row:min(row+pageRows, v.Rows())]
		levels = levels[:0]
		end := at
		for _, d := range page {
			if d {
				levels = append(levels, 1)
				end++
			} else {
				levels = append(levels, 0)
			}
		}
		body := appendHybrid(make([]byte, 4), levels, 1)
		binary.LittleEndian.PutUint32(body, uint32(len(body)-4))
		switch c.encoding {
		case encDelta:
			body = appendDelta(body, v.Ints[at:end], width)
		case encDict:
			body = appendHybrid(append(body, byte(width)), index[at:end], width)
		default:
			body = appendPlain(body, v, at, end)
		}
		c.raw += w.page(0, int64(len(page)), c.encoding, body)
		at = end
	}
	c.size = w.info.Size - start
	return c
}

// dictionary returns the distinct texts in plain encoding and the index of
// each value, or a nil index when a dictionary would not save space.
func dictionary(v *Values) (dict []byte, index []uint64, n int) {
	seen := make(map[string]uint64, 64)
	index = make([]uint64, 0, len(v.Ends))
	for i := range v.Ends {
		text := v.text(i)
		at, ok := seen[string(text)]
		if !ok {
			at = uint64(len(seen))
			if at == maxDict || at > 100 && at > uint64(i)/2 {
				return nil, nil, 0
			}
			seen[string(text)] = at
			dict = append(binary.LittleEndian.AppendUint32(dict, uint32(len(text))), text...)
		}
		index = append(index, at)
	}
	if len(seen) == 0 {
		return nil, nil, 0
	}
	return dict, index, len(seen)
}

func appendPlain(b []byte, v *Values, from, to int) []byte {
	switch v.Type {
	case Boolean:
		bits := make([]uint64, to-from)
		for i, x := range v.Ints[from:to] {
			bits[i] = uint64(x)
		}
		return appendPacked(b, bits, 1)
	case Double:
		for _, x := range v.Floats[from:to] {
			b = binary.LittleEndian.AppendUint64(b, math.Float64bits(x))
		}
	case Float:
		for _, x := range v.Floats[from:to] {
			b = binary.LittleEndian.AppendUint32(b, math.Float32bits(float32(x)))
		}
	case String:
		for i := from; i < to; i++ {
			t := v.text(i)
			b = append(binary.LittleEndian.AppendUint32(b, uint32(len(t))), t...)
		}
	}
	return b
}

// page writes a header and a compressed body. It returns the size that the
// page would have without compression.
func (w *Writer) page(kind, values, encoding int64, body []byte) int64 {
	packed := w.zstd.EncodeAll(body, nil)
	t := &thriftWriter{}
	t.item(func() {
		t.int(1, tI32, kind)
		t.int(2, tI32, int64(len(body)))
		t.int(3, tI32, int64(len(packed)))
		if kind == 2 {
			t.structure(7, func() {
				t.int(1, tI32, values)
				t.int(2, tI32, encoding)
			})
			return
		}
		t.structure(5, func() {
			t.int(1, tI32, values)
			t.int(2, tI32, encoding)
			t.int(3, tI32, encRLE)
			t.int(4, tI32, encRLE)
		})
	})
	w.write(t.b)
	w.write(packed)
	return int64(len(t.b) + len(body))
}

// Close writes the footer. The Writer cannot be used after that.
func (w *Writer) Close() (Info, error) {
	w.flush()
	if w.err != nil {
		return Info{}, w.err
	}
	t := &thriftWriter{}
	t.item(func() { w.footer(t) })
	w.write(binary.LittleEndian.AppendUint32(t.b, uint32(len(t.b))))
	w.write([]byte("PAR1"))
	info, err := w.info, w.err
	w.err = errors.New("parquet: writer is closed")
	return info, err
}

func (w *Writer) footer(t *thriftWriter) {
	t.int(1, tI32, 2)
	t.list(2, tStruct, len(w.columns)+1, func(i int) {
		t.item(func() {
			if i == 0 {
				t.string(4, "table")
				t.int(5, tI32, int64(len(w.columns)))
				return
			}
			writeColumn(t, w.columns[i-1])
		})
	})
	t.int(3, tI64, w.info.Rows)
	t.list(4, tStruct, len(w.groups), func(i int) {
		g := w.groups[i]
		t.item(func() {
			t.list(1, tStruct, len(g.chunks), func(k int) {
				t.item(func() { writeChunk(t, w.columns[k], g.chunks[k]) })
			})
			t.int(2, tI64, g.raw)
			t.int(3, tI64, g.rows)
			t.int(5, tI64, g.start)
			t.int(6, tI64, g.size)
		})
	})
	t.string(6, createdBy)
	// Without the column orders readers must ignore min and max.
	t.list(7, tStruct, len(w.columns), func(int) { t.item(func() { t.structure(1, func() {}) }) })
}

var physical = map[Type]int64{Boolean: 0, Int: 1, Date: 1, Long: 2, Timestamp: 2, TimestampTZ: 2, Float: 4, Double: 5, String: 6}

func writeColumn(t *thriftWriter, c Column) {
	t.int(1, tI32, physical[c.Type])
	t.int(3, tI32, 1) // optional
	t.string(4, c.Name)
	switch c.Type {
	case String:
		t.int(6, tI32, 0)
	case Date:
		t.int(6, tI32, 6)
	case TimestampTZ:
		t.int(6, tI32, 10)
	}
	if c.ID != 0 {
		t.int(9, tI32, int64(c.ID))
	}
	switch c.Type {
	case String:
		t.structure(10, func() { t.structure(1, func() {}) })
	case Date:
		t.structure(10, func() { t.structure(6, func() {}) })
	case Timestamp, TimestampTZ:
		t.structure(10, func() {
			t.structure(8, func() {
				t.bool(1, c.Type == TimestampTZ)
				t.structure(2, func() { t.structure(2, func() {}) })
			})
		})
	}
}

func writeChunk(t *thriftWriter, c Column, k chunk) {
	t.int(2, tI64, 0)
	t.structure(3, func() {
		t.int(1, tI32, physical[c.Type])
		encodings := []int64{encRLE, k.encoding}
		if k.dict > 0 {
			encodings = append(encodings, encPlain)
		}
		t.list(2, tI32, len(encodings), func(i int) { t.b = binary.AppendVarint(t.b, encodings[i]) })
		t.list(3, tBinary, 1, func(int) { t.raw(c.Name) })
		t.int(4, tI32, codecZstd)
		t.int(5, tI64, k.values)
		t.int(6, tI64, k.raw)
		t.int(7, tI64, k.size)
		t.int(9, tI64, k.data)
		if k.dict > 0 {
			t.int(11, tI64, k.dict)
		}
		t.structure(12, func() {
			t.int(3, tI64, k.nulls)
			low, high := plainBound(c.Type, k.low), plainBound(c.Type, k.high)
			if low != nil && high != nil && len(low) <= maxBound && len(high) <= maxBound {
				t.string(5, string(high))
				t.string(6, string(low))
			}
		})
	})
}

func plainBound(t Type, v any) []byte {
	switch x := v.(type) {
	case bool:
		if x {
			return []byte{1}
		}
		return []byte{0}
	case int64:
		if physical[t] == 1 {
			return binary.LittleEndian.AppendUint32(nil, uint32(x))
		}
		return binary.LittleEndian.AppendUint64(nil, uint64(x))
	case float64:
		if t == Float {
			return binary.LittleEndian.AppendUint32(nil, math.Float32bits(float32(x)))
		}
		return binary.LittleEndian.AppendUint64(nil, math.Float64bits(x))
	case []byte:
		if x == nil {
			return []byte{}
		}
		return x
	}
	return nil
}
