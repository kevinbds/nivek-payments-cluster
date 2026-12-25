//go:build !js

package parquet

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"
	"testing/quick"
)

var columns = []Column{{1, "flag", Boolean}, {2, "small", Int}, {3, "pos", Long}, {4, "ratio", Double}, {5, "at", TimestampTZ}, {6, "local", Timestamp},
	{7, "day", Date}, {8, "status", String}, {9, "id", String}, {10, "single", Float}, {11, "never", String}, {12, "constant", String}}

// fill appends n rows that exercise each encoding: runs, noise, nulls, huge
// jumps, empty texts.
func fill(r *rand.Rand, cols []*Values, n int) {
	for i := range n {
		for k, v := range cols {
			if k == 10 || k < 10 && r.IntN(10) == 0 {
				v.Null()
				continue
			}
			switch v.Type {
			case Boolean:
				v.Bool(i%40 < 30)
			case Int:
				v.Int(int64(int32(r.Uint32())))
			case Long:
				if r.IntN(500) == 0 {
					v.Int(int64(r.Uint64()))
				} else {
					v.Int(int64(i) * 3)
				}
			case Double:
				v.Float(r.NormFloat64())
			case Float:
				v.Float(float64(float32(r.NormFloat64())))
			case Date:
				v.Int(20000 + int64(i/1000))
			case Timestamp, TimestampTZ:
				v.Int(1_700_000_000_000_000 + int64(i)*1000 + r.Int64N(1000))
			case String:
				switch k {
				case 7:
					v.Bytes([]byte([]string{"approved", "declined", "", "ação"}[r.IntN(4)]))
				case 8:
					v.Bytes(fmt.Appendf(nil, "%016x%016x", r.Uint64(), r.Uint64()))
				default:
					v.Bytes([]byte("BRL"))
				}
			}
		}
	}
}

func write(t testing.TB, rows, groupBytes int) ([]byte, Info, []*Values) {
	t.Helper()
	var out bytes.Buffer
	w, err := NewWriter(&out, columns, groupBytes)
	if err != nil {
		t.Fatal(err)
	}
	all := make([]*Values, len(columns))
	for i, c := range columns {
		all[i] = NewValues(c.Type)
	}
	r := rand.New(rand.NewPCG(1, uint64(rows)))
	for done := 0; done < rows; {
		n := min(1+r.IntN(300), rows-done)
		batch := make([]*Values, len(columns))
		for i, c := range columns {
			batch[i] = NewValues(c.Type)
		}
		fill(r, batch, n)
		for i := range columns {
			w.Values[i].Append(batch[i], 0, n)
			all[i].Append(batch[i], 0, n)
		}
		if err := w.EndRows(n); err != nil {
			t.Fatal(err)
		}
		done += n
	}
	info, err := w.Close()
	if err != nil {
		t.Fatal(err)
	}
	if info.Size != int64(out.Len()) || info.Rows != int64(rows) {
		t.Fatalf("info says %d bytes and %d rows, want %d and %d", info.Size, info.Rows, out.Len(), rows)
	}
	return out.Bytes(), info, all
}

func fetch(b []byte) Fetch { return func(off, n int64) ([]byte, error) { return b[off : off+n], nil } }

func same(a, b *Values) bool {
	eq := func(x, y any) bool {
		return reflect.ValueOf(x).Len() == 0 && reflect.ValueOf(y).Len() == 0 || reflect.DeepEqual(x, y)
	}
	return a.Type == b.Type && eq(a.Defined, b.Defined) && eq(a.Ints, b.Ints) && eq(a.Floats, b.Floats) && eq(a.Text, b.Text) && eq(a.Ends, b.Ends)
}

func TestRoundTrip(t *testing.T) {
	for _, c := range []struct{ rows, group int }{{0, 0}, {1, 0}, {7, 0}, {8, 0}, {25_000, 0}, {60_000, 1 << 20}} {
		b, info, want := write(t, c.rows, c.group)
		f, err := Open(fetch(b), int64(len(b)))
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(f.Columns, columns) || c.group > 0 && f.Groups < 3 {
			t.Fatalf("%d groups, columns %v", f.Groups, f.Columns)
		}
		got := make([]*Values, len(columns))
		for i, c := range columns {
			got[i] = NewValues(c.Type)
		}
		for g := range f.Groups {
			part, err := f.ReadGroup(g)
			if err != nil {
				t.Fatal(err)
			}
			for i, v := range part {
				got[i].Append(v, 0, v.Rows())
			}
		}
		for i := range columns {
			if !same(got[i], want[i]) {
				t.Fatalf("%d rows: column %s differs", c.rows, columns[i].Name)
			}
			// The footer and the writer must agree, except on texts too long for it.
			a, b := f.Info.Columns[i], info.Columns[i]
			if a.Nulls != b.Nulls || a.Values != b.Values || a.Bytes != b.Bytes || !reflect.DeepEqual(a.Min, b.Min) || !reflect.DeepEqual(a.Max, b.Max) {
				t.Fatalf("column %s: footer %+v, writer %+v", columns[i].Name, a, b)
			}
		}
	}
}

func TestIntegerEncodings(t *testing.T) {
	delta := func(v []int64) bool {
		got, err := readDelta(appendDelta(nil, v, 64), len(v), 64)
		return err == nil && (len(v) == 0 && len(got) == 0 || reflect.DeepEqual(got, v))
	}
	if err := quick.Check(delta, nil); err != nil {
		t.Error(err)
	}
	if !delta([]int64{math.MinInt64, math.MaxInt64, 0, -1, math.MinInt64}) {
		t.Error("overflow")
	}
	hybrid := func(v []uint64, w uint8, runs uint8) bool {
		width := int(w % 33)
		for i := range v {
			v[i] &= 1<<width - 1
			if i > 0 && uint8(v[i]*31) < runs {
				v[i] = v[i-1]
			}
		}
		got, err := readHybrid(appendHybrid(nil, v, width), len(v), width)
		return err == nil && (len(v) == 0 || reflect.DeepEqual(got, v))
	}
	if err := quick.Check(hybrid, &quick.Config{MaxCount: 2000}); err != nil {
		t.Error(err)
	}
	for width := 1; width <= 64; width++ {
		v := make([]uint64, 67)
		for i := range v {
			v[i] = rand.Uint64() >> (64 - width)
		}
		got := make([]uint64, len(v))
		if err := unpack(got, appendPacked(nil, v, width), width); err != nil || !reflect.DeepEqual(got, v) {
			t.Fatalf("width %d: %v", width, err)
		}
	}
}

// readAll reads a file that may be damaged.
func readAll(b []byte) error {
	f, err := Open(func(off, n int64) ([]byte, error) {
		if off < 0 || n < 0 || off > int64(len(b))-n {
			return nil, errors.New("the reader asked for bytes outside of the file")
		}
		return b[off : off+n], nil
	}, int64(len(b)))
	if err != nil {
		return err
	}
	for g := range f.Groups {
		if _, err := f.ReadGroup(g); err != nil {
			return err
		}
	}
	return nil
}

// small writes a file with two row groups.
func small(t testing.TB) []byte {
	t.Helper()
	var out bytes.Buffer
	w, err := NewWriter(&out, columns, 0)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		fill(rand.New(rand.NewPCG(1, 1)), w.Values, 12)
		_ = w.EndRows(12)
		w.flush()
	}
	if info, err := w.Close(); err != nil || len(info.RowGroups) != 2 {
		t.Fatal(info.RowGroups, err)
	}
	return out.Bytes()
}

// A damaged file gives an error, never a panic.
func TestDamaged(t *testing.T) {
	b := small(t)
	if err := readAll(b); err != nil {
		t.Fatal(err)
	}
	footer := len(b) - 8 - int(binary.LittleEndian.Uint32(b[len(b)-8:]))
	for i := range b {
		values := []byte{0x55}
		if i >= footer { // every number that the reader starts from
			values = []byte{0x55, 0x01, 0x80, 0xff}
		}
		for _, x := range values {
			bad := bytes.Clone(b)
			bad[i] ^= x
			_ = readAll(bad)
		}
	}
}

func FuzzRead(f *testing.F) {
	f.Add(small(f))
	f.Fuzz(func(_ *testing.T, b []byte) { _ = readAll(b) })
}

// A file may give only one of the two bounds.
func TestHalfOfTheBounds(t *testing.T) {
	for _, chunks := range [][2][2]any{
		{{int64(1), int64(2)}, {int64(1), nil}}, {{int64(1), int64(2)}, {nil, int64(2)}},
		{{int64(1), nil}, {int64(1), int64(2)}}, {{nil, int64(2)}, {int64(1), int64(2)}},
	} {
		c := ColumnInfo{Column: Column{Type: Long}}
		for _, x := range chunks {
			c.add(1, 1, 0, x[0], x[1])
		}
		if c.Min != nil || c.Max != nil {
			t.Errorf("%v: %v to %v, but one chunk does not say", chunks, c.Min, c.Max)
		}
	}
}

// The numbers in a file are not believed before there is data for them: a pod
// cannot recover from an allocation of gigabytes.
func TestClaims(t *testing.T) {
	page := func(rows int64) []byte {
		body := append([]byte{0, 0, 0, 0}, binary.AppendUvarint(nil, uint64(rows)<<1)...)
		body = append(body, 0) // one run of nulls
		binary.LittleEndian.PutUint32(body, uint32(len(body)-4))
		return body
	}
	read := func(rows, limit int64) (uint64, error) {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		err := readPage(NewValues(Long), nil, message{1: rows, 2: int64(encPlain)}, page(rows), limit)
		runtime.ReadMemStats(&after)
		return after.TotalAlloc - before.TotalAlloc, err
	}
	if _, err := read(1000, 1000); err != nil {
		t.Fatal(err)
	}
	if n, err := read(1<<28, 1<<28); err == nil || n > 1<<20 {
		t.Errorf("a page of %d bytes with 2^28 rows allocated %d MiB: %v", len(page(1<<28)), n>>20, err)
	}
	if _, err := read(1000, 999); err == nil {
		t.Error("a page has more rows than its column")
	}
	// A level says that a row has a value, so 255 of them in one row is a lie.
	body := page(1000)
	body[len(body)-1] = 0xff
	body = binary.AppendUvarint(append(body, 0), 255_000<<1) // indexes without bits
	dict := &Values{Type: Long, Ints: []int64{7}, Defined: []bool{true}}
	if v := NewValues(Long); readPage(v, dict, message{1: int64(1000), 2: int64(encDict)}, body, 1000) == nil {
		t.Errorf("%d rows have %d values", v.Rows(), len(v.Ints))
	}

	b, _, _ := write(t, 60, 0)
	for name, change := range map[string]func(group, column message){
		"start of a column": func(_, c message) { c[9] = int64(math.MaxInt64 - 10); delete(c, 11) },
		"size of a column":  func(_, c message) { c[7] = int64(math.MaxInt64) },
		"rows of a column":  func(_, c message) { c[5] = int64(59) },
		"rows of a group":   func(g, _ message) { g[3] = int64(61) },
	} {
		f, err := Open(fetch(b), int64(len(b)))
		if err != nil {
			t.Fatal(err)
		}
		group := f.meta.list(4)[0].(message)
		change(group, group.list(1)[2].(message).msg(3))
		if _, err := f.ReadGroup(0); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	f, err := Open(fetch(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	f.meta[3] = int64(61)
	if err := (&File{size: f.size, meta: f.meta}).describe(); err == nil {
		t.Error("rows of the file: no error")
	}
}

// pyarrow is the referee: it must read the same values, types, field ids and
// statistics. LAKE_PYTHON points to an interpreter that has it.
func TestPyArrowReads(t *testing.T) {
	python := os.Getenv("LAKE_PYTHON")
	if python == "" {
		t.Skip("LAKE_PYTHON is not set")
	}
	b, _, want := write(t, 60_000, 1<<20)
	path := filepath.Join(t.TempDir(), "f.parquet")
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command(python, "-I", "-c", `
import sys, json, pyarrow.parquet as pq, pyarrow.compute as pc, pyarrow as pa
f = pq.ParquetFile(sys.argv[1]); t = f.read(); r = {}
for i, c in enumerate(t.schema):
    a = t[c.name]
    if pa.types.is_temporal(a.type): a = a.cast(pa.int32() if pa.types.is_date(a.type) else pa.int64())
    s = f.metadata.row_group(0).column(i).statistics
    r[c.name] = {'type': str(c.type), 'id': int(c.metadata[b'PARQUET:field_id']), 'nulls': a.null_count, 'values': a.drop_null().to_pylist(), 'stats': bool(s.has_min_max)}
print(json.dumps({'groups': f.metadata.num_row_groups, 'columns': r}))`, path).Output()
	if err != nil {
		t.Fatalf("%v\n%s", err, err.(*exec.ExitError).Stderr)
	}
	var got struct {
		Groups  int
		Columns map[string]struct {
			Type   string
			ID     int
			Nulls  int
			Values []any
			Stats  bool
		}
	}
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatal(err)
	}
	types := map[Type]string{Boolean: "bool", Int: "int32", Long: "int64", Double: "double", Float: "float", Date: "date32[day]", Timestamp: "timestamp[us]", TimestampTZ: "timestamp[us, tz=UTC]", String: "string"}
	for i, c := range columns {
		g, w := got.Columns[c.Name], want[i]
		if g.Type != types[c.Type] || g.ID != c.ID || g.Nulls != w.Rows()-w.count() || len(g.Values) != w.count() || g.Stats != (c.Name != "never") {
			t.Fatalf("%s: type %s id %d nulls %d values %d stats %v", c.Name, g.Type, g.ID, g.Nulls, len(g.Values), g.Stats)
		}
		for k, x := range g.Values {
			ok := false
			switch x := x.(type) {
			case bool:
				ok = x == (w.Ints[k] == 1)
			case string:
				ok = x == string(w.text(k))
			case float64: // integers lose digits here, equally on both sides
				if w.Ints != nil {
					ok = x == float64(w.Ints[k])
				} else {
					ok = x == w.Floats[k]
				}
			}
			if !ok {
				t.Fatalf("%s value %d: pyarrow read %v", c.Name, k, x)
			}
		}
	}
}

func BenchmarkWrite(b *testing.B) {
	batch := make([]*Values, len(columns))
	for i, c := range columns {
		batch[i] = NewValues(c.Type)
	}
	fill(rand.New(rand.NewPCG(1, 2)), batch, 100_000)
	b.ReportAllocs()
	for b.Loop() {
		w, _ := NewWriter(&bytes.Buffer{}, columns, 0)
		for i := range columns {
			w.Values[i].Append(batch[i], 0, 100_000)
		}
		_ = w.EndRows(100_000)
		info, err := w.Close()
		if err != nil {
			b.Fatal(err)
		}
		b.ReportMetric(float64(info.Size)/1e5, "B/row")
	}
	b.ReportMetric(1e5*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
}
