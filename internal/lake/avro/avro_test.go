package avro

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
)

const sample = `{"type":"record","name":"r","fields":[
 {"name":"id","type":"long","field-id":1},{"name":"name","type":["null","string"]},{"name":"ok","type":"boolean"},{"name":"x","type":"double"},
 {"name":"raw","type":["null","bytes"]},{"name":"day","type":["null",{"type":"int","logicalType":"date"}]},
 {"name":"sizes","type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"kv","fields":[{"name":"key","type":"int"},{"name":"value","type":"long"}]}}]}]}`

func records(n int) []Record {
	var all []Record
	for i := range n {
		r := Record{"id": int64(math.MinInt64 + i), "name": nil, "ok": i%2 == 0, "x": float64(i) / 3, "raw": []byte{0, byte(i)}, "day": int64(-i), "sizes": nil}
		if i%3 == 0 {
			r["name"], r["sizes"] = strings.Repeat("ü", i%50), []any{Record{"key": int64(1), "value": int64(i)}, Record{"key": int64(2), "value": int64(-1)}}
		}
		all = append(all, r)
	}
	return all
}

// read collects the records of a file.
func read(b []byte) (meta map[string]string, all []Record, err error) {
	meta, err = Unmarshal(b, func(r Record) error { all = append(all, r); return nil })
	return meta, all, err
}

func TestRoundTrip(t *testing.T) {
	for _, n := range []int{0, 1, 5000} { // 5000 needs more than one block
		want := records(n)
		b, err := Marshal(sample, map[string]string{"content": "data"}, want)
		if err != nil {
			t.Fatal(err)
		}
		meta, got, err := read(b)
		if err != nil || meta["content"] != "data" {
			t.Fatal(meta, err)
		}
		if len(got) != n || n > 0 && !reflect.DeepEqual(got, want) {
			t.Fatalf("%d records do not match", n)
		}
	}
}

// Damaged files give an error, never a panic or an endless loop.
func TestDamaged(t *testing.T) {
	b, err := Marshal(sample, nil, records(40))
	if err != nil {
		t.Fatal(err)
	}
	for cut := range len(b) {
		if _, got, err := read(b[:cut]); err == nil && len(got) == 40 {
			t.Fatalf("cut at %d of %d went unnoticed", cut, len(b))
		}
		flipped := bytes.Clone(b)
		flipped[cut] ^= 0x41
		_, _, _ = read(flipped)
	}
	if _, err := Marshal(sample, nil, []Record{{"id": "text"}}); err == nil || !strings.Contains(fmt.Sprint(err), "id") {
		t.Fatalf("wrong type accepted: %v", err)
	}
}

// A wrong number of records or items is an error. Entries that go missing here
// would leave the table with the next version of a manifest.
func TestDamagedCount(t *testing.T) {
	file := func(schema string, head, body []byte) []byte {
		sync := bytes.Repeat([]byte{7}, 16)
		b := append(bytes.Clone(magic), 2)
		b = appendBytes(appendBytes(b, schemaKey), schema)
		b = append(append(b, 0), sync...)
		return append(appendBytes(append(b, head...), body), sync...)
	}
	const long = `{"type":"record","name":"r","fields":[{"name":"x","type":"long"}]}`
	three := []byte{2, 4, 6}
	if _, got, err := read(file(long, binary.AppendVarint(nil, 3), three)); err != nil || len(got) != 3 {
		t.Fatalf("%d records, %v", len(got), err)
	}
	for _, n := range []int64{math.MinInt64, -3, 0, 1, 2, 4, 1 << 40, math.MaxInt64} {
		if _, got, err := read(file(long, binary.AppendVarint(nil, n), three)); err == nil {
			t.Errorf("a block of 3 records that says %d gave %d", n, len(got))
		}
	}

	// Types that take no bytes have no end that would stop a loop.
	const (
		empty = `{"type":"record","name":"r","fields":[]}`
		nulls = `{"type":"record","name":"r","fields":[{"name":"x","type":{"type":"array","items":"null"}}]}`
	)
	many := binary.AppendVarint(nil, 1<<40)
	for name, b := range map[string][]byte{"records": file(empty, many, nil), "items": file(nulls, []byte{2}, append(many, 0)),
		"items with a size": file(nulls, []byte{2}, append(binary.AppendVarint(nil, math.MinInt64), 0, 0))} {
		if _, got, err := read(b); err == nil {
			t.Errorf("%s: %d bytes gave %d records and no error", name, len(b), len(got))
		}
	}
}

func TestBlockLimit(t *testing.T) {
	const text = `{"type":"record","name":"r","fields":[{"name":"x","type":"string"}]}`
	b, err := Marshal(text, nil, []Record{{"x": strings.Repeat("x", maxBlock)}})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := read(b); err == nil || !strings.Contains(err.Error(), "more than") {
		t.Fatalf("%d bytes that inflate to more than %d: %v", len(b), maxBlock, err)
	}
}
