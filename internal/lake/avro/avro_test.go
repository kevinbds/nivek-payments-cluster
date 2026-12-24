package avro

import (
	"bytes"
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

func TestRoundTrip(t *testing.T) {
	for _, n := range []int{0, 1, 5000} { // 5000 needs more than one block
		want := records(n)
		b, err := Marshal(sample, map[string]string{"content": "data"}, want)
		if err != nil {
			t.Fatal(err)
		}
		meta, got, err := Unmarshal(b)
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
		if _, got, err := Unmarshal(b[:cut]); err == nil && len(got) == 40 {
			t.Fatalf("cut at %d of %d went unnoticed", cut, len(b))
		}
		flipped := bytes.Clone(b)
		flipped[cut] ^= 0x41
		_, _, _ = Unmarshal(flipped)
	}
	if _, err := Marshal(sample, nil, []Record{{"id": "text"}}); err == nil || !strings.Contains(fmt.Sprint(err), "id") {
		t.Fatalf("wrong type accepted: %v", err)
	}
}
