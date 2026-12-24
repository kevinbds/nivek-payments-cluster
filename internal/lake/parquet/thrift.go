package parquet

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

// The footer and the page headers use the Thrift compact protocol. This is
// the part of it that Parquet needs.

const (
	tTrue   = 1
	tFalse  = 2
	tI16    = 4
	tI32    = 5
	tI64    = 6
	tDouble = 7
	tBinary = 8
	tList   = 9
	tStruct = 12
)

type thriftWriter struct {
	b    []byte
	last int16
}

func (w *thriftWriter) field(id int16, kind byte) {
	// Fields are always written in order and close together.
	w.b = append(w.b, byte(id-w.last)<<4|kind)
	w.last = id
}

func (w *thriftWriter) int(id int16, kind byte, v int64) {
	w.field(id, kind)
	w.b = binary.AppendVarint(w.b, v)
}

func (w *thriftWriter) bool(id int16, v bool) {
	if v {
		w.field(id, tTrue)
	} else {
		w.field(id, tFalse)
	}
}

func (w *thriftWriter) raw(v string) {
	w.b = append(binary.AppendUvarint(w.b, uint64(len(v))), v...)
}

func (w *thriftWriter) string(id int16, v string) { w.field(id, tBinary); w.raw(v) }

// structure writes a nested struct; f writes its fields.
func (w *thriftWriter) structure(id int16, f func()) { w.field(id, tStruct); w.item(f) }

func (w *thriftWriter) item(f func()) {
	outer := w.last
	w.last = 0
	f()
	w.b = append(w.b, 0)
	w.last = outer
}

func (w *thriftWriter) list(id int16, kind byte, n int, f func(i int)) {
	w.field(id, tList)
	if n < 15 {
		w.b = append(w.b, byte(n)<<4|kind)
	} else {
		w.b = binary.AppendUvarint(append(w.b, 0xf0|kind), uint64(n))
	}
	for i := range n {
		f(i)
	}
}

// message is a decoded struct: integers are int64, binaries []byte, lists
// []any and structs message. Unknown fields stay there and nobody reads them.
type message map[int16]any

func (m message) int(id int16) int64 { v, _ := m[id].(int64); return v }

func (m message) text(id int16) string { v, _ := m[id].([]byte); return string(v) }

func (m message) msg(id int16) message { v, _ := m[id].(message); return v }

func (m message) list(id int16) []any { v, _ := m[id].([]any); return v }

var errThrift = errors.New("malformed thrift data")

type thriftReader struct {
	b   []byte
	err error
}

func (r *thriftReader) byte() byte {
	if len(r.b) == 0 {
		r.err = errThrift
		return 0
	}
	c := r.b[0]
	r.b = r.b[1:]
	return c
}

func (r *thriftReader) uvarint() uint64 {
	v, n := binary.Uvarint(r.b)
	if n <= 0 {
		r.err = errThrift
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *thriftReader) varint() int64 {
	u := r.uvarint()
	return int64(u>>1) ^ -int64(u&1)
}

func (r *thriftReader) take(n uint64) []byte {
	if n > uint64(len(r.b)) {
		r.err = errThrift
		return nil
	}
	v := r.b[:n:n]
	r.b = r.b[n:]
	return v
}

func (r *thriftReader) message(depth int) message {
	m := message{}
	var id int16
	for r.err == nil {
		head := r.byte()
		if head == 0 {
			break
		}
		if delta := int16(head >> 4); delta != 0 {
			id += delta
		} else {
			id = int16(r.varint())
		}
		switch kind := head & 15; kind {
		case tTrue, tFalse:
			m[id] = kind == tTrue
		default:
			m[id] = r.value(kind, depth)
		}
	}
	return m
}

func (r *thriftReader) value(kind byte, depth int) any {
	if depth > 16 {
		r.err = errThrift
	}
	if r.err != nil {
		return nil
	}
	switch kind {
	case tTrue, tFalse: // inside a list
		return r.byte() == tTrue
	case 3:
		return int64(int8(r.byte()))
	case tI16, tI32, tI64:
		return r.varint()
	case tDouble:
		b := r.take(8)
		if b == nil {
			return nil
		}
		return math.Float64frombits(binary.LittleEndian.Uint64(b))
	case tBinary:
		return r.take(r.uvarint())
	case tList, 10:
		head := r.byte()
		n := uint64(head >> 4)
		if n == 15 {
			n = r.uvarint()
		}
		if n > uint64(len(r.b)) {
			r.err = errThrift
			return nil
		}
		list := make([]any, 0, n)
		for range n {
			list = append(list, r.value(head&15, depth+1))
		}
		return list
	case tStruct:
		return r.message(depth + 1)
	}
	r.err = fmt.Errorf("%w: type %d", errThrift, kind)
	return nil
}
