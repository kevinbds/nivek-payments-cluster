// Package parquet writes the files of the lake and reads them back for
// compaction. It knows flat tables of optional columns, zstd, and the
// encodings that pay off for events: dictionaries for repeated text and delta
// packing for integers. The footer reader also accepts files of other writers.
//
// The general purpose libraries add 13 MB (parquet-go) or 40 MB (arrow-go) to
// a binary that every visitor downloads. lake/README.md has the comparison.
package parquet

import (
	"bytes"
	"math"
)

// Type of a column. The names are the ones Iceberg uses.
type Type string

// Supported types. Timestamps are microseconds since 1970, dates are days.
const (
	Boolean     Type = "boolean"
	Int         Type = "int"
	Long        Type = "long"
	Float       Type = "float"
	Double      Type = "double"
	Date        Type = "date"
	Timestamp   Type = "timestamp"
	TimestampTZ Type = "timestamptz"
	String      Type = "string"
)

// Column of a file. ID is the Iceberg field id, which survives renames.
type Column struct {
	ID   int
	Name string
	Type Type
}

// Values is one column of many rows. Only one of the slices is used,
// according to the type; nulls take no room in it.
type Values struct {
	Type    Type
	Defined []bool // one per row
	Ints    []int64
	Floats  []float64
	Text    []byte
	Ends    []uint32 // end of each text in Text
}

// NewValues returns an empty column.
func NewValues(t Type) *Values { return &Values{Type: t} }

// Null appends a missing value.
func (v *Values) Null() { v.Defined = append(v.Defined, false) }

// Int appends to an int, long, date or timestamp column.
func (v *Values) Int(x int64) { v.Defined = append(v.Defined, true); v.Ints = append(v.Ints, x) }

// Bool appends to a boolean column.
func (v *Values) Bool(x bool) {
	if x {
		v.Int(1)
	} else {
		v.Int(0)
	}
}

// Float appends to a float or double column.
func (v *Values) Float(x float64) {
	v.Defined = append(v.Defined, true)
	v.Floats = append(v.Floats, x)
}

// Bytes appends to a string column and copies x.
func (v *Values) Bytes(x []byte) {
	v.Defined = append(v.Defined, true)
	v.Text = append(v.Text, x...)
	v.Ends = append(v.Ends, uint32(len(v.Text)))
}

// Rows is the length, nulls included.
func (v *Values) Rows() int { return len(v.Defined) }

func (v *Values) text(i int) []byte {
	start := uint32(0)
	if i > 0 {
		start = v.Ends[i-1]
	}
	return v.Text[start:v.Ends[i]]
}

func (v *Values) count() int { return len(v.Ints) + len(v.Floats) + len(v.Ends) }

func (v *Values) bytes() int {
	return len(v.Defined) + 8*(len(v.Ints)+len(v.Floats)) + len(v.Text) + 4*len(v.Ends)
}

func (v *Values) reset() {
	v.Defined, v.Ints, v.Floats, v.Text, v.Ends = v.Defined[:0], v.Ints[:0], v.Floats[:0], v.Text[:0], v.Ends[:0]
}

// Append copies rows [from, to) of another column of the same type. Values
// before from are skipped by counting, so calls should go forward in order.
func (v *Values) Append(o *Values, from, to int) {
	at := 0
	for _, d := range o.Defined[:from] {
		if d {
			at++
		}
	}
	end := at
	for _, d := range o.Defined[from:to] {
		if d {
			end++
		}
	}
	v.Defined = append(v.Defined, o.Defined[from:to]...)
	if at == end {
		return
	}
	switch {
	case o.Ints != nil:
		v.Ints = append(v.Ints, o.Ints[at:end]...)
	case o.Floats != nil:
		v.Floats = append(v.Floats, o.Floats[at:end]...)
	default:
		start := uint32(0)
		if at > 0 {
			start = o.Ends[at-1]
		}
		shift := uint32(len(v.Text)) - start
		v.Text = append(v.Text, o.Text[start:o.Ends[end-1]]...)
		for _, e := range o.Ends[at:end] {
			v.Ends = append(v.Ends, e+shift)
		}
	}
}

// ColumnInfo is what a table format wants to know about a column of a file.
type ColumnInfo struct {
	Column
	Bytes    int64 // compressed
	Values   int64 // nulls included
	Nulls    int64
	Min, Max any // int64, float64, bool or []byte; nil when unknown
}

// Info describes a finished file.
type Info struct {
	Rows      int64
	Size      int64
	Columns   []ColumnInfo
	RowGroups []int64 // where each one starts
}

// bounds returns the smallest and the largest value, nil when all are null.
func (v *Values) bounds() (low, high any) {
	switch {
	case len(v.Ints) > 0:
		a, b := v.Ints[0], v.Ints[0]
		for _, x := range v.Ints {
			a, b = min(a, x), max(b, x)
		}
		if v.Type == Boolean {
			return a != 0, b != 0
		}
		return a, b
	case len(v.Floats) > 0:
		a, b := math.Inf(1), math.Inf(-1)
		for _, x := range v.Floats {
			if math.IsNaN(x) {
				return nil, nil // the order of NaN is not defined
			}
			a, b = min(a, x), max(b, x)
		}
		// Readers may treat the zeros as different values.
		if a == 0 {
			a = math.Copysign(0, -1)
		}
		if b == 0 {
			b = 0
		}
		return a, b
	case len(v.Ends) > 0:
		a, b := v.text(0), v.text(0)
		for i := range v.Ends {
			if x := v.text(i); bytes.Compare(x, a) < 0 {
				a = x
			} else if bytes.Compare(x, b) > 0 {
				b = x
			}
		}
		return bytes.Clone(a), bytes.Clone(b)
	}
	return nil, nil
}

// widen merges the bounds of two row groups, which must all be known.
func widen(low, high, a, b any) (any, any) {
	switch x := a.(type) {
	case int64:
		return min(low.(int64), x), max(high.(int64), b.(int64))
	case float64:
		return min(low.(float64), x), max(high.(float64), b.(float64))
	case bool:
		return low.(bool) && x, high.(bool) || b.(bool)
	case []byte:
		if bytes.Compare(x, low.([]byte)) < 0 {
			low = x
		}
		if y := b.([]byte); bytes.Compare(y, high.([]byte)) > 0 {
			high = y
		}
	}
	return low, high
}

// add accumulates one chunk into the summary of its column.
func (c *ColumnInfo) add(size, values, nulls int64, low, high any) {
	switch {
	case values == nulls: // says nothing about bounds
	case c.Values == c.Nulls:
		c.Min, c.Max = low, high
	case low == nil || high == nil || c.Min == nil || c.Max == nil:
		c.Min, c.Max = nil, nil
	default:
		c.Min, c.Max = widen(c.Min, c.Max, low, high)
	}
	c.Bytes, c.Values, c.Nulls = c.Bytes+size, c.Values+values, c.Nulls+nulls
}
