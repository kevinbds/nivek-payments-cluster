package bronze

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/lake/iceberg"
	"github.com/kevinbds/nivek-payments-cluster/internal/lake/parquet"
)

// maxColumns stops a source that uses data as column names. The columns that
// this package adds do not count: one of them takes the values of the others.
const maxColumns = 500

// block is a group of rows in columns, built without knowing the columns
// beforehand. A column appears with its first value that is not null.
type block struct {
	schema iceberg.Schema // its types win over what the values look like
	hints  map[string]parquet.Type
	cols   []*column
	index  map[string]int
	rows   int
}

type column struct {
	name   string
	values *parquet.Values
	fixed  bool // the table has it, or someone declared it
}

func newBlock(s iceberg.Schema, hints map[string]parquet.Type) *block {
	return &block{schema: s, hints: hints, index: map[string]int{}}
}

var errColumns = fmt.Errorf("more than %d columns", maxColumns)

func (b *block) column(name string, guess parquet.Type) (*column, error) {
	if i, ok := b.index[name]; ok {
		return b.cols[i], nil
	}
	if len(b.cols) >= maxColumns && !strings.HasPrefix(name, "_") {
		return nil, errColumns
	}
	c := &column{name: name}
	if f, ok := b.schema.Lookup(name); ok {
		guess, c.fixed = f.Type, true
	} else if t, ok := b.hints[name]; ok {
		guess, c.fixed = t, true
	}
	c.values = parquet.NewValues(guess)
	c.values.Defined = make([]bool, b.rows, b.rows+64)
	b.index[name] = len(b.cols)
	b.cols = append(b.cols, c)
	return c, nil
}

// end finishes a row: columns that got no value are null in it.
func (b *block) end() {
	b.rows++
	for _, c := range b.cols {
		if c.values.Rows() < b.rows {
			c.values.Null()
		}
	}
}

// undo forgets the values given since the last end.
func (b *block) undo() {
	for _, c := range b.cols {
		v := c.values
		for v.Rows() > b.rows {
			last := len(v.Defined) - 1
			if v.Defined[last] {
				switch {
				case v.Type == parquet.String:
					v.Ends = v.Ends[:len(v.Ends)-1]
					v.Text = v.Text[:end(v.Ends)]
				case v.Type == parquet.Double || v.Type == parquet.Float:
					v.Floats = v.Floats[:len(v.Floats)-1]
				default:
					v.Ints = v.Ints[:len(v.Ints)-1]
				}
			}
			v.Defined = v.Defined[:last]
		}
	}
}

func end(ends []uint32) uint32 {
	if len(ends) == 0 {
		return 0
	}
	return ends[len(ends)-1]
}

// long, text and moment write the columns that this package adds to every row.
func (b *block) long(name string, v int64) {
	if c, err := b.column(name, parquet.Long); err == nil {
		c.values.Int(v)
	}
}

func (b *block) moment(name string, t time.Time) {
	if c, err := b.column(name, parquet.TimestampTZ); err == nil {
		c.values.Int(t.UnixMicro())
	}
}

func (b *block) text(name string, v []byte) {
	if c, err := b.column(name, parquet.String); err == nil {
		c.values.Bytes(v)
	}
}

// json adds one value of a JSON object.
func (b *block) json(name string, v jsontext.Value) error {
	guess := parquet.String
	switch v.Kind() {
	case 'n':
		return nil
	case 't', 'f':
		guess = parquet.Boolean
	case '0':
		if guess = parquet.Double; !fraction(v) {
			guess = parquet.Long
			if _, err := strconv.ParseInt(string(v), 10, 64); err != nil {
				guess = parquet.String // as a double it would silently change
			}
		}
	}
	c, err := b.column(name, guess)
	if err != nil {
		return err
	}
	if v.Kind() == '"' {
		s, err := jsontext.AppendUnquote(nil, v)
		if err != nil {
			return err
		}
		return c.parse(s, true)
	}
	if !c.fixed && c.values.Type == parquet.Long && v.Kind() == '0' && fraction(v) {
		c.promote()
	}
	return c.parse(v, false)
}

func fraction(number []byte) bool { return slices.ContainsFunc(number, isFraction) }

func isFraction(c byte) bool { return c == '.' || c == 'e' || c == 'E' }

// promote turns the integers seen so far into doubles, unless one of them
// would change.
func (c *column) promote() {
	if slices.ContainsFunc(c.values.Ints, func(n int64) bool { return n > 1<<53 || n < -1<<53 }) {
		return
	}
	for _, n := range c.values.Ints {
		c.values.Floats = append(c.values.Floats, float64(n))
	}
	c.values.Ints, c.values.Type = nil, parquet.Double
}

// exact tells if f, which was read from a number, has all of its digits.
func exact(number []byte, f float64) bool {
	if len(number) <= 15 && math.Abs(f) >= 0x1p-1022 {
		return true // a double always keeps 15 digits, except next to zero
	}
	digits := significant(number)
	return bytes.Equal(digits, significant(strconv.AppendFloat(nil, f, 'e', len(digits)-1, 64)))
}

// significant returns the digits of a number between the zeros on both ends.
func significant(number []byte) []byte {
	if i := bytes.IndexAny(number, "eE"); i >= 0 {
		number = number[:i]
	}
	digits := make([]byte, 0, len(number))
	for _, c := range number {
		if c >= '0' && c <= '9' {
			digits = append(digits, c)
		}
	}
	return bytes.Trim(digits, "0")
}

// misfit is a value that the type of the column cannot hold.
type misfit struct {
	column string
	kind   parquet.Type
	value  string
}

func (m misfit) Error() string {
	return fmt.Sprintf("column %s: %q is not a %s", m.column, m.value, m.kind)
}

// parse adds a value given as text. quoted tells a JSON string from a bare
// literal: "5" does not go into a column of numbers by accident.
func (c *column) parse(s []byte, quoted bool) error {
	bad := func() error {
		text := string(s[:min(len(s), 60)])
		return misfit{c.name, c.values.Type, strings.ToValidUTF8(text, "?")}
	}
	v := c.values
	switch v.Type {
	case parquet.String:
		v.Bytes(s)
	case parquet.Boolean:
		switch {
		case !quoted && string(s) == "true":
			v.Bool(true)
		case !quoted && string(s) == "false":
			v.Bool(false)
		default:
			return bad()
		}
	case parquet.Int, parquet.Long:
		if quoted {
			return bad()
		}
		n, err := strconv.ParseInt(string(s), 10, 64)
		if err != nil {
			// 1.0 and 1e3 are integers too, as long as nothing is lost.
			f, err := strconv.ParseFloat(string(s), 64)
			if err != nil || f != math.Trunc(f) || math.Abs(f) >= 1<<53 || !exact(s, f) {
				return bad()
			}
			n = int64(f)
		}
		if v.Type == parquet.Int && int64(int32(n)) != n {
			return bad()
		}
		v.Int(n)
	case parquet.Float, parquet.Double:
		f, err := strconv.ParseFloat(string(s), 64)
		if quoted || err != nil || !exact(s, f) {
			return bad()
		}
		v.Float(f)
	case parquet.Timestamp, parquet.TimestampTZ:
		t, err := parseTime(string(s))
		if err != nil {
			return bad()
		}
		v.Int(t.UnixMicro())
	case parquet.Date:
		t, err := time.Parse(time.DateOnly, string(s))
		if err != nil {
			return bad()
		}
		v.Int(t.Unix() / 86400)
	default:
		return bad()
	}
	return nil
}

func parseTime(s string) (t time.Time, err error) {
	// Without a zone it is UTC. Postgres writes a space where ISO has a T.
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02 15:04:05.999999999Z07:00", "2006-01-02T15:04:05.999999999", time.DateTime, time.DateOnly} {
		if t, err = time.Parse(layout, s); err == nil {
			return t, nil
		}
	}
	return t, err
}

// object calls f with each member of a JSON object. Broken JSON and repeated
// names are errors.
func object(raw []byte, f func(name string, v jsontext.Value) error) error {
	d := jsontext.NewDecoder(strings.NewReader(string(raw)))
	if k := d.PeekKind(); k != '{' {
		if _, err := d.ReadValue(); err != nil {
			return clean(err)
		}
		return errors.New("not a JSON object")
	}
	if _, err := d.ReadToken(); err != nil {
		return clean(err)
	}
	for d.PeekKind() != '}' {
		name, err := d.ReadToken()
		if err != nil {
			return clean(err)
		}
		key := name.String() // before the next read, which reuses the buffer
		v, err := d.ReadValue()
		if err != nil {
			return clean(err)
		}
		if err := f(key, v); err != nil {
			return err
		}
	}
	if _, err := d.ReadToken(); err != nil {
		return clean(err)
	}
	if k := d.PeekKind(); k != 0 {
		return errors.New("text after the JSON object")
	}
	return nil
}

func clean(err error) error { return fmt.Errorf("invalid JSON: %w", err) }

// missing lists the columns that the table does not have.
func (b *block) missing(s iceberg.Schema) []iceberg.Field {
	var out []iceberg.Field
	for _, c := range b.cols {
		if _, ok := s.Lookup(c.name); !ok {
			out = append(out, iceberg.Field{Name: c.name, Type: c.values.Type})
		}
	}
	return out
}

// appendTo copies rows [from, to) to a file.
func (b *block) appendTo(w *iceberg.FileWriter, from, to int) error {
	for i, f := range w.Schema.Fields {
		if at, ok := b.index[f.Name]; ok {
			if b.cols[at].values.Type != f.Type {
				return fmt.Errorf("column %s is %s here and %s in the table", f.Name, b.cols[at].values.Type, f.Type)
			}
			w.Values[i].Append(b.cols[at].values, from, to)
			continue
		}
		for range to - from {
			w.Values[i].Null()
		}
	}
	return w.EndRows(to - from)
}
