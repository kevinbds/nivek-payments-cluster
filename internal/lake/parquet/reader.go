package parquet

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/klauspost/compress/s2"
	"github.com/klauspost/compress/zstd"
)

// What the reader accepts of one page. The numbers in a file may be damaged,
// and memory is reserved on their word: a few bytes can claim any number of
// rows. Writers stay far below.
const (
	maxPageRows  = 1 << 20
	maxPageBytes = 64 << 20
)

// Fetch returns n bytes from an offset of a file.
type Fetch func(offset, n int64) ([]byte, error)

// File is an open file.
type File struct {
	Columns []Column
	Info    Info
	Groups  int

	fetch Fetch
	size  int64
	meta  message
	zstd  *zstd.Decoder
}

// Open reads the footer with one request when it fits in the last 64 KiB.
func Open(fetch Fetch, size int64) (*File, error) {
	n := min(size, 64<<10)
	if n < 12 {
		return nil, errors.New("not a parquet file")
	}
	tail, err := fetch(size-n, n)
	if err != nil {
		return nil, err
	}
	if string(tail[n-4:]) != "PAR1" {
		return nil, errors.New("not a parquet file")
	}
	length := int64(binary.LittleEndian.Uint32(tail[n-8:]))
	if length+8 > size {
		return nil, errors.New("parquet footer is larger than the file")
	}
	if length+8 > n {
		if tail, err = fetch(size-length-8, length+8); err != nil {
			return nil, err
		}
	}
	r := &thriftReader{b: tail[int64(len(tail))-length-8 : len(tail)-8]}
	f := &File{fetch: fetch, size: size, meta: r.message(0)}
	if r.err != nil {
		return nil, r.err
	}
	return f, f.describe()
}

func (f *File) describe() error {
	elements := f.meta.list(2)
	for i, e := range elements {
		m, _ := e.(message)
		if i == 0 {
			continue
		}
		c, err := readColumn(m)
		if err != nil {
			return err
		}
		f.Columns = append(f.Columns, c)
		f.Info.Columns = append(f.Info.Columns, ColumnInfo{Column: c})
	}
	f.Info.Rows, f.Info.Size = f.meta.int(3), f.size
	groups := f.meta.list(4)
	f.Groups = len(groups)
	rows := int64(0)
	for i := range groups {
		chunks, n, err := f.chunks(i)
		if err != nil {
			return err
		}
		rows += n
		f.Info.RowGroups = append(f.Info.RowGroups, start(chunks[0]))
		for k, m := range chunks {
			stats := m.msg(12)
			nulls, known := stats[3].(int64)
			if !known {
				return fmt.Errorf("column %s has no null count", f.Columns[k].Name)
			}
			low, high := readBound(f.Columns[k].Type, stats[6]), readBound(f.Columns[k].Type, stats[5])
			f.Info.Columns[k].add(m.int(7), m.int(5), nulls, low, high)
		}
	}
	if rows != f.Info.Rows {
		return fmt.Errorf("the row groups have %d rows, and the file says %d", rows, f.Info.Rows)
	}
	return nil
}

// chunks returns the columns of a row group and how many rows it has.
func (f *File) chunks(g int) ([]message, int64, error) {
	m, _ := f.meta.list(4)[g].(message)
	list, rows := m.list(1), m.int(3)
	if len(list) != len(f.Columns) || len(list) == 0 {
		return nil, 0, errors.New("row group does not match the schema")
	}
	out := make([]message, len(list))
	for i, c := range list {
		cm, _ := c.(message)
		out[i] = cm.msg(3)
		size := out[i].int(7)
		if out[i].int(5) != rows || rows < 0 || size < 0 || size > f.size || start(out[i]) < 0 || start(out[i]) > f.size-size {
			return nil, 0, fmt.Errorf("column %s of a row group does not fit the file", f.Columns[i].Name)
		}
	}
	return out, rows, nil
}

// start of a chunk: the dictionary comes first when there is one.
func start(m message) int64 {
	if d := m.int(11); d > 0 {
		return min(d, m.int(9))
	}
	return m.int(9)
}

func readColumn(m message) (Column, error) {
	c := Column{ID: int(m.int(9)), Name: m.text(4)}
	logical := m.msg(10)
	converted, hasConverted := m[6].(int64)
	unknown := fmt.Errorf("column %s: parquet type %d with annotation %v %v is not supported", c.Name, m.int(1), m[6], logical)
	if m.int(5) > 0 || m.int(3) == 2 {
		return c, fmt.Errorf("column %s: nested types are not supported", c.Name)
	}
	switch physicalType := m.int(1); {
	case physicalType == 0:
		c.Type = Boolean
	case physicalType == 1 && (logical.msg(6) != nil || converted == 6 && hasConverted):
		c.Type = Date
	case physicalType == 1 && (!hasConverted && logical == nil || converted >= 15 && converted <= 17): // signed, up to 32 bits
		c.Type = Int
	case physicalType == 2 && logical.msg(8) != nil:
		ts := logical.msg(8)
		if ts.msg(2).msg(2) == nil {
			return c, unknown // Iceberg v2 only has microseconds
		}
		c.Type = Timestamp
		if utc, _ := ts[1].(bool); utc {
			c.Type = TimestampTZ
		}
	case physicalType == 2 && (!hasConverted && logical == nil || converted == 18):
		c.Type = Long
	case physicalType == 4:
		c.Type = Float
	case physicalType == 5:
		c.Type = Double
	case physicalType == 6 && (hasConverted && converted == 0 || logical.msg(1) != nil):
		c.Type = String
	default:
		return c, unknown
	}
	return c, nil
}

func readBound(t Type, raw any) any {
	b, ok := raw.([]byte)
	if !ok {
		return nil
	}
	switch p := physical[t]; {
	case p == 0 && len(b) == 1:
		return b[0] != 0
	case p == 1 && len(b) == 4:
		return int64(int32(binary.LittleEndian.Uint32(b)))
	case p == 2 && len(b) == 8:
		return int64(binary.LittleEndian.Uint64(b))
	case p == 4 && len(b) == 4:
		return float64(math.Float32frombits(binary.LittleEndian.Uint32(b)))
	case p == 5 && len(b) == 8:
		return math.Float64frombits(binary.LittleEndian.Uint64(b))
	case p == 6:
		return b
	}
	return nil
}

// ReadGroup decodes all columns of one row group, with a single request.
func (f *File) ReadGroup(g int) ([]*Values, error) {
	chunks, _, err := f.chunks(g)
	if err != nil {
		return nil, err
	}
	from, to := start(chunks[0]), int64(0)
	for _, m := range chunks {
		from, to = min(from, start(m)), max(to, start(m)+m.int(7))
	}
	b, err := f.fetch(from, to-from)
	if err != nil {
		return nil, err
	}
	if f.zstd == nil {
		if f.zstd, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true), zstd.WithDecoderMaxMemory(maxPageBytes)); err != nil {
			return nil, err
		}
	}
	out := make([]*Values, len(chunks))
	for i, m := range chunks {
		at := start(m) - from
		if out[i], err = f.column(f.Columns[i].Type, m, b[at:at+m.int(7)]); err != nil {
			return nil, fmt.Errorf("column %s: %w", f.Columns[i].Name, err)
		}
	}
	return out, nil
}

func (f *File) decompress(codec int64, b []byte, size int64) (out []byte, err error) {
	switch codec {
	case codecNone:
		out = b
	case codecSnappy:
		// The body has a length of its own, and Decode reserves that.
		if n, err := s2.DecodedLen(b); err != nil || n > maxPageBytes {
			return nil, errData
		}
		out, err = s2.Decode(nil, b)
	case codecZstd:
		out, err = f.zstd.DecodeAll(b, nil)
	default:
		return nil, fmt.Errorf("parquet codec %d is not supported", codec)
	}
	if err == nil && int64(len(out)) != size {
		err = errData
	}
	return out, err
}

func (f *File) column(t Type, m message, b []byte) (*Values, error) {
	v := NewValues(t)
	var dict *Values
	for int64(v.Rows()) < m.int(5) {
		r := &thriftReader{b: b}
		head := r.message(0)
		if r.err != nil {
			return nil, r.err
		}
		size := head.int(3)
		if size < 0 || size > int64(len(r.b)) {
			return nil, errData
		}
		body, err := f.decompress(m.int(4), r.b[:size], head.int(2))
		if err != nil {
			return nil, err
		}
		b = r.b[size:]
		switch head.int(1) {
		case 2:
			dict = NewValues(t)
			if err := readPlain(dict, body, int(head.msg(7).int(1))); err != nil {
				return nil, err
			}
		case 0:
			if err := readPage(v, dict, head.msg(5), body, m.int(5)-int64(v.Rows())); err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("parquet page type %d is not supported", head.int(1))
		}
	}
	return v, nil
}

// readPage adds the rows of a page, at most limit.
func readPage(v, dict *Values, head message, body []byte, limit int64) error {
	if n := head.int(1); len(body) < 4 || n <= 0 || n > min(limit, maxPageRows) {
		return errData
	}
	rows := int(head.int(1))
	n := int(binary.LittleEndian.Uint32(body))
	if n > len(body)-4 {
		return errData
	}
	levels, err := readHybrid(body[4:4+n], rows, 1)
	if err != nil {
		return err
	}
	body = body[4+n:]
	count := 0
	for _, l := range levels {
		v.Defined = append(v.Defined, l == 1)
		count += int(l)
	}
	switch encoding := head.int(2); encoding {
	case encPlain:
		return readPlainValues(v, body, count)
	case encDelta:
		width := 64
		if physical[v.Type] == 1 {
			width = 32
		}
		ints, err := readDelta(body, count, width)
		if err != nil {
			return err
		}
		v.Ints = append(v.Ints, ints...)
	case encDict, 2:
		if len(body) == 0 || dict == nil || body[0] > 32 {
			return errData
		}
		index, err := readHybrid(body[1:], count, int(body[0]))
		if err != nil {
			return err
		}
		text := len(v.Text)
		for _, i := range index {
			if i >= uint64(dict.count()) || len(v.Text)-text > maxPageBytes {
				return errData
			}
			switch {
			case dict.Ends != nil:
				v.Text = append(v.Text, dict.text(int(i))...)
				v.Ends = append(v.Ends, uint32(len(v.Text)))
			case dict.Ints != nil:
				v.Ints = append(v.Ints, dict.Ints[i])
			default:
				v.Floats = append(v.Floats, dict.Floats[i])
			}
		}
	default:
		return fmt.Errorf("parquet encoding %d is not supported", encoding)
	}
	return nil
}

func readPlain(v *Values, b []byte, n int) error {
	if err := readPlainValues(v, b, n); err != nil {
		return err
	}
	for range n {
		v.Defined = append(v.Defined, true)
	}
	return nil
}

func readPlainValues(v *Values, b []byte, n int) error {
	width := map[int64]int{1: 4, 2: 8, 4: 4, 5: 8}[physical[v.Type]]
	if n < 0 || n > len(b)*8 || n*width > len(b) {
		return errData
	}
	switch physical[v.Type] {
	case 0:
		bits := make([]uint64, n)
		if err := unpack(bits, b, 1); err != nil {
			return err
		}
		for _, x := range bits {
			v.Ints = append(v.Ints, int64(x))
		}
	case 1:
		for i := range n {
			v.Ints = append(v.Ints, int64(int32(binary.LittleEndian.Uint32(b[4*i:]))))
		}
	case 2:
		for i := range n {
			v.Ints = append(v.Ints, int64(binary.LittleEndian.Uint64(b[8*i:])))
		}
	case 4:
		for i := range n {
			v.Floats = append(v.Floats, float64(math.Float32frombits(binary.LittleEndian.Uint32(b[4*i:]))))
		}
	case 5:
		for i := range n {
			v.Floats = append(v.Floats, math.Float64frombits(binary.LittleEndian.Uint64(b[8*i:])))
		}
	case 6:
		for range n {
			if len(b) < 4 {
				return errData
			}
			size := int(binary.LittleEndian.Uint32(b))
			if size > len(b)-4 {
				return errData
			}
			v.Text = append(v.Text, b[4:4+size]...)
			v.Ends = append(v.Ends, uint32(len(v.Text)))
			b = b[4+size:]
		}
	}
	return nil
}
