//go:build !js

package models

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/lake/iceberg"
	"github.com/kevinbds/nivek-payments-cluster/internal/lake/laketest"
	"github.com/kevinbds/nivek-payments-cluster/internal/lake/parquet"
	"github.com/kevinbds/nivek-payments-cluster/internal/objectstore/s3"
	"github.com/kevinbds/nivek-payments-cluster/lake"
)

type row = map[string]any

const (
	payments  = "bronze.payments_payments"
	transfers = "bronze.ledger_transfers"
)

func catalog(url string) *iceberg.Catalog {
	return &iceberg.Catalog{S3: laketest.Client(url), Bucket: "lake"}
}

// add commits rows to a bronze table in one file, with the columns they have.
func add(t *testing.T, c *iceberg.Catalog, table string, rows ...row) {
	t.Helper()
	tb, err := c.LoadOrCreate(t.Context(), table, []iceberg.Field{{Name: "_op", Type: parquet.String}, {Name: "_lsn", Type: parquet.Long}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var more []iceberg.Field
	for _, r := range rows {
		for _, name := range slices.Sorted(maps.Keys(r)) {
			f := iceberg.Field{Name: name, Type: parquet.String}
			switch r[name].(type) {
			case nil:
				continue
			case int64:
				f.Type = parquet.Long
			case float64:
				f.Type = parquet.Double
			}
			if !slices.Contains(more, f) {
				more = append(more, f)
			}
		}
	}
	if err := tb.Commit(t.Context(), func(tx *iceberg.Tx) error { return tx.AddColumns(more) }); err != nil {
		t.Fatal(err)
	}
	w, err := tb.NewFile(t.Context(), nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		for i, f := range w.Schema.Fields {
			switch v := r[f.Name].(type) {
			case nil:
				w.Values[i].Null()
			case int64:
				w.Values[i].Int(v)
			case float64:
				w.Values[i].Float(v)
			case string:
				w.Values[i].Bytes([]byte(v))
			}
		}
	}
	if err := w.EndRows(len(rows)); err != nil {
		t.Fatal(err)
	}
	f, err := w.Finish()
	if err != nil {
		t.Fatal(err)
	}
	if err := tb.Commit(t.Context(), func(tx *iceberg.Tx) error { return tx.Append([]iceberg.DataFile{f}, nil) }); err != nil {
		t.Fatal(err)
	}
}

func stamp(at time.Time) string { return at.Format("2006-01-02T15:04:05.999999-07:00") }

// payment is one version of a payment, as cdc would send it.
func payment(id string, lsn int64, status string, amount int64, created, updated time.Time) row {
	return row{"_op": "u", "_lsn": lsn, "id": id, "merchant_id": "shop-1", "customer_id": "c-1", "amount": amount, "currency": "BRL", "method": "pix",
		"country": "BR", "device_id": "d-1", "status": status, "created_at": stamp(created), "updated_at": stamp(updated)}
}

func runner(t *testing.T, url, query string) *Runner {
	t.Helper()
	models, err := Load(lake.Models)
	if err != nil {
		t.Fatal(err)
	}
	return &Runner{Catalog: catalog(url), Query: &Query{URL: query, HTTP: http.DefaultClient}, Models: models}
}

// must runs every model and expects them to have an outcome.
func (r *Runner) must(t *testing.T, full bool, outcomes ...string) map[string]Run {
	t.Helper()
	runs, err := r.Run(t.Context(), full, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range r.Models {
		if run := runs[m.Name]; !slices.Contains(outcomes, run.Outcome) {
			t.Fatalf("%s: %+v, want %v", m.Name, run, outcomes)
		}
	}
	return runs
}

// table returns the rows of a table through the query pod, as text.
func (r *Runner) table(t *testing.T, sql string) []string {
	t.Helper()
	rows, err := r.Query.rows(t.Context(), sql, nil)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]string, len(rows))
	for i, x := range rows {
		b, err := json.Marshal(x)
		if err != nil {
			t.Fatal(err)
		}
		out[i] = string(b)
	}
	return out
}

var tables = []string{"silver.payments", "silver.transfers", "gold.daily_volume", "gold.daily_outcomes", "gold.settlement_time", "gold.merchant_ranking"}

func (r *Runner) everything(t *testing.T) map[string][]string {
	t.Helper()
	all := map[string][]string{}
	for _, name := range tables {
		all[name] = r.table(t, "from "+name+" order by all")
		if len(all[name]) == 0 {
			t.Fatalf("%s is empty", name)
		}
	}
	return all
}

func same(t *testing.T, what string, got, want map[string][]string) {
	t.Helper()
	for name := range want {
		if len(got[name]) != len(want[name]) {
			t.Errorf("%s: %s has %d rows, want %d", what, name, len(got[name]), len(want[name]))
			continue
		}
		for i := range want[name] {
			if got[name][i] != want[name][i] {
				t.Errorf("%s: %s row %d\n got %s\nwant %s", what, name, i, got[name][i], want[name][i])
				break
			}
		}
	}
}

// history makes the changes of n payments and their transfers over three days.
func history(random *rand.Rand, n int) (pay, move []row) {
	start := time.Date(2026, 3, 1, 22, 0, 0, 0, time.FixedZone("", -3*3600))
	lsn := int64(0)
	next := func() int64 { lsn += 1 + random.Int64N(3); return lsn }
	for i := range n {
		id := fmt.Sprintf("p-%04d", i)
		at := start.Add(time.Duration(random.Int64N(int64(60 * time.Hour)))).Round(time.Microsecond)
		p := payment(id, 0, "received", 1+random.Int64N(100_000), at, at)
		p["merchant_id"], p["method"], p["currency"] = fmt.Sprintf("shop-%d", random.IntN(9)), []string{"card", "pix", "boleto"}[random.IntN(3)], []string{"BRL", "USD"}[random.IntN(2)]
		step := func(op, status string, more row) {
			p = maps.Clone(p)
			at = at.Add(time.Duration(1 + random.Int64N(int64(6*time.Hour)))).Round(time.Microsecond)
			p["_op"], p["_lsn"], p["status"], p["updated_at"] = op, next(), status, stamp(at)
			maps.Copy(p, more)
			pay = append(pay, p)
		}
		step("c", "received", nil)
		if random.IntN(20) == 0 {
			step("d", "received", nil)
			continue
		}
		if random.IntN(10) == 0 {
			continue
		}
		step("u", "scored", row{"score": random.Float64(), "model": "rules-1"})
		if random.IntN(5) == 0 {
			step("u", "declined", row{"reason": "velocity"})
			continue
		}
		step("u", "approved", nil)
		status, reason := "posted", any(nil)
		if random.IntN(8) == 0 {
			status, reason = "rejected", "insufficient_funds"
		}
		move = append(move, row{"_op": "c", "_lsn": next(), "id": "t-" + id, "payment_id": id, "kind": "payment", "status": status, "reason": reason, "currency": p["currency"], "created_at": stamp(at)})
		if status == "posted" {
			step("u", "settled", nil)
		} else {
			step("u", "failed", row{"reason": reason})
		}
	}
	return pay, move
}

// expect computes the tables without SQL.
func expect(t *testing.T, pay []row) (silver, volume, outcomes []string) {
	latest := map[string]row{}
	for _, p := range pay {
		id := p["id"].(string)
		if old := latest[id]; old == nil || p["_lsn"].(int64) > old["_lsn"].(int64) {
			latest[id] = p
		}
	}
	utc := func(v any) time.Time {
		at, err := time.Parse("2006-01-02T15:04:05.999999-07:00", v.(string))
		if err != nil {
			t.Fatal(err)
		}
		return at.UTC()
	}
	list := func(v ...any) string { b, _ := json.Marshal(v); return string(b) }
	type sum struct{ count, amount int64 }
	settled, days := map[[3]string]sum{}, map[[2]string]map[string]int64{}
	for _, id := range slices.Sorted(maps.Keys(latest)) {
		p := latest[id]
		silver = append(silver, list(id, p["status"], p["amount"], p["score"], utc(p["created_at"]).Format(time.DateOnly), p["_lsn"], p["_op"] == "d"))
		if p["_op"] == "d" {
			continue
		}
		status, method := p["status"].(string), p["method"].(string)
		if status == "settled" {
			k := [3]string{utc(p["updated_at"]).Format(time.DateOnly), p["currency"].(string), method}
			settled[k] = sum{settled[k].count + 1, settled[k].amount + p["amount"].(int64)}
		}
		k := [2]string{utc(p["created_at"]).Format(time.DateOnly), method}
		if days[k] == nil {
			days[k] = map[string]int64{}
		}
		days[k][status]++
		days[k]["all"]++
	}
	keys := slices.SortedFunc(maps.Keys(settled), func(a, b [3]string) int { return slices.Compare(a[:], b[:]) })
	for _, k := range keys {
		volume = append(volume, list(k[0], k[1], k[2], settled[k].count, settled[k].amount))
	}
	for _, k := range slices.SortedFunc(maps.Keys(days), func(a, b [2]string) int { return slices.Compare(a[:], b[:]) }) {
		d := days[k]
		done := d["settled"] + d["declined"] + d["failed"]
		outcomes = append(outcomes, list(k[0], k[1], d["all"], d["settled"], d["declined"], d["failed"], d["all"]-done, float64(d["settled"])/float64(done), float64(d["declined"])/float64(done)))
	}
	return silver, volume, outcomes
}

// Whatever the order of arrival, the repeats and the batches, the tables are
// those of the latest versions, and a full rebuild changes nothing.
func TestIncrementalEqualsFull(t *testing.T) {
	url := laketest.Store(t, nil)
	r := runner(t, url, laketest.Query(t, url))
	seed := uint64(time.Now().UnixNano())
	t.Logf("seed %d", seed)
	random := rand.New(rand.NewPCG(seed, 1))
	pay, move := history(random, 400)

	// Changes arrive mostly in order, some much later, and some twice.
	shuffle := func(rows []row) []row {
		place := map[int]float64{}
		for i := range rows {
			if place[i] = float64(i) + random.Float64()*20; random.IntN(10) == 0 {
				place[i] += random.Float64() * float64(len(rows))
			}
		}
		order := slices.SortedFunc(maps.Keys(place), func(a, b int) int { return cmp.Compare(place[a], place[b]) })
		var out []row
		for _, i := range order {
			if out = append(out, rows[i]); random.IntN(10) == 0 {
				out = append(out, rows[random.IntN(i+1)])
			}
		}
		return out
	}
	slices.SortFunc(pay, func(a, b row) int { return cmp.Compare(a["_lsn"].(int64), b["_lsn"].(int64)) })
	late := shuffle(pay)
	incremental := 0
	for len(late) > 0 {
		for range 1 + random.IntN(3) {
			n := min(1+random.IntN(400), len(late))
			if n > 0 {
				add(t, r.Catalog, payments, late[:n]...)
			}
			late = late[n:]
		}
		if len(late) == 0 {
			add(t, r.Catalog, transfers, shuffle(move)...)
		}
		if run := r.must(t, false, Built, Current)["silver.payments"]; !run.Full {
			incremental++
		}
	}
	if incremental == 0 {
		t.Fatal("no run was incremental, so this test shows nothing")
	}
	t.Logf("%d changes, %d incremental runs", len(pay), incremental)

	silver, volume, outcomes := expect(t, pay)
	got := map[string][]string{
		"silver.payments":     r.table(t, "select id, status, amount, score, created_on, _lsn, _deleted from silver.payments order by id"),
		"gold.daily_volume":   r.table(t, "select day, currency, method, payments, volume from gold.daily_volume order by all"),
		"gold.daily_outcomes": r.table(t, "select day, method, created, settled, declined, failed, pending, approval_rate, fraud_rate from gold.daily_outcomes order by day, method"),
	}
	same(t, "incremental", got, map[string][]string{"silver.payments": silver, "gold.daily_volume": volume, "gold.daily_outcomes": outcomes})

	before := r.everything(t)
	if run := r.must(t, true, Built)["silver.payments"]; !run.Full || run.RowsRead < int64(len(pay)) {
		t.Fatalf("not a full rebuild: %+v", run)
	}
	same(t, "full", r.everything(t), before)
	// Several batches per run have to merge with each other, too.
	r.BatchBytes = 1
	r.must(t, true, Built)
	same(t, "full in small batches", r.everything(t), before)

	// Another pod finds everything done.
	runner(t, url, r.Query.URL).must(t, false, Current)

	// Compaction changes the files of the source and no row.
	tb, err := r.Catalog.Load(t.Context(), payments)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := tb.CompactTable(t.Context(), iceberg.Compaction{MinFiles: 2, SmallBytes: 1 << 20, MaxBytes: 1 << 20}); n == 0 || err != nil {
		t.Fatal(n, err)
	}
	r.must(t, false, Built, Current)
	same(t, "after compaction", r.everything(t), before)

	// The files left in the store are those of some snapshot.
	for _, name := range tables {
		tb, err := r.Catalog.Load(t.Context(), name)
		if err != nil {
			t.Fatal(err)
		}
		if n, err := tb.RemoveOrphans(t.Context(), 0); n != 0 || err != nil {
			t.Errorf("%s: %d files that nobody needs (%v)", name, n, err)
		}
	}

	var outside struct {
		Rows, Settled, Volume int64
		Days                  []string
		Field                 map[string]string
	}
	laketest.Python(t, url, `
p, d = table('silver.payments'), table('gold.daily_volume')
a = p.scan(row_filter="status == 'settled' and _deleted == false").to_arrow()
out({'rows': p.scan().to_arrow().num_rows, 'settled': a.num_rows, 'volume': pc.sum(d.scan().to_arrow()['volume']).as_py(),
     'days': sorted({str(f.file.partition[0]) for f in p.scan().plan_files()}), 'field': {f.name: str(f.field_type) for f in p.schema().fields}})`, &outside)
	var count, sum int64
	for _, line := range volume {
		var v []any
		_ = json.Unmarshal([]byte(line), &v)
		count, sum = count+int64(v[3].(float64)), sum+int64(v[4].(float64))
	}
	if outside.Rows != 400 || outside.Settled != count || outside.Volume != sum || len(outside.Days) < 3 || outside.Field["settled_at"] != "timestamptz" {
		t.Errorf("pyiceberg: %+v, want %d settled with %d", outside, count, sum)
	}
}

var noon = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

func TestBadBatchIsNotPublished(t *testing.T) {
	url := laketest.Store(t, nil)
	r := runner(t, url, laketest.Query(t, url))
	add(t, r.Catalog, payments, payment("a", 1, "settled", 100, noon, noon.Add(time.Second)))
	add(t, r.Catalog, transfers, row{"_op": "c", "_lsn": int64(2), "id": "t", "payment_id": "a", "kind": "payment", "status": "posted", "currency": "BRL", "created_at": stamp(noon)})
	r.must(t, false, Built)
	good := r.everything(t)

	// The same payment gets a new version that breaks two tests.
	bad := payment("a", 3, "refunded", -5, noon, noon.Add(time.Minute))
	add(t, r.Catalog, payments, bad, payment("b", 4, "settled", 7, noon, noon.Add(time.Second)))
	runs, err := r.Run(t.Context(), false, nil)
	if err != nil {
		t.Fatal(err)
	}
	run := runs["silver.payments"]
	if run.Outcome != Failed || run.Tests["accepted_values(status)"] != 1 || run.Tests["amount_is_positive"] != 1 || run.Tests["unique(id)"] != 0 || !strings.Contains(run.Error, ErrTests.Error()) {
		t.Fatalf("%+v", run)
	}
	for _, name := range tables[1:] {
		if runs[name].Outcome != Blocked {
			t.Errorf("%s: %+v", name, runs[name])
		}
	}
	same(t, "after the bad batch", r.everything(t), good)
	silver, err := r.Catalog.Load(t.Context(), "silver.payments")
	if err != nil {
		t.Fatal(err)
	}
	if n, err := silver.RemoveOrphans(t.Context(), 0); n != 0 || err != nil {
		t.Errorf("the bad batch left %d files (%v)", n, err)
	}

	// The next version repairs it, and nothing of the batch was lost.
	add(t, r.Catalog, payments, payment("a", 5, "settled", 50, noon, noon.Add(time.Hour)))
	r.must(t, false, Built, Current)
	if got := fmt.Sprint(r.table(t, "select payments, volume from gold.daily_volume")); got != "[[2,57]]" {
		t.Errorf("gold: %s", got)
	}

	// A transfer of a payment that does not exist.
	add(t, r.Catalog, transfers, row{"_op": "c", "_lsn": int64(6), "id": "x", "payment_id": "nobody", "kind": "payment", "status": "posted", "currency": "BRL", "created_at": stamp(noon)})
	if runs, err = r.Run(t.Context(), false, nil); err != nil || runs["silver.transfers"].Tests["relationships(payment_id)"] != 1 || runs["silver.transfers"].Outcome != Failed {
		t.Fatalf("%+v %v", runs["silver.transfers"], err)
	}
	// The loop leaves it alone until a table that the tests read changes, too.
	again, err := r.turn(t.Context(), false, nil, false)
	if err != nil || !again["silver.transfers"].At.Equal(runs["silver.transfers"].At) || again["silver.transfers"].Outcome != Failed {
		t.Errorf("%+v %v", again["silver.transfers"], err)
	}
	add(t, r.Catalog, payments, payment("nobody", 7, "settled", 1, noon, noon.Add(time.Second)))
	if runs, err = r.turn(t.Context(), false, nil, false); err != nil || runs["silver.transfers"].Outcome != Built {
		t.Errorf("%+v %v", runs["silver.transfers"], err)
	}
}

// pod is a query pod that does as it is told. Every model has one column, k.
type pod struct {
	build  func(w http.ResponseWriter, folder string)
	broken int // rows that break the first test
	builds atomic.Int32
}

func (p *pod) start(t *testing.T) (url string) {
	t.Helper()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req request
		_ = json.NewDecoder(r.Body).Decode(&req)
		switch {
		case r.URL.Path == "/v1/build":
			p.builds.Add(1)
			p.build(w, req.Folder)
		case strings.Contains(req.SQL, "(describe "):
			_, _ = w.Write([]byte(`{"rows":[["k","BIGINT"]]}`))
		case r.URL.Path == "/v1/query":
			_, _ = fmt.Fprintf(w, `{"rows":[[%d]]}`, p.broken)
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	t.Cleanup(s.Close)
	return s.URL
}

// single has one model with one test over bronze.x, which has a row.
func single(t *testing.T, url string, p *pod) *Runner {
	t.Helper()
	r := runner(t, url, p.start(t))
	r.Models = custom(t, "-- materialized: table\n-- not_null: k\n-- source bronze.x: k BIGINT", "select k from bronze.x")
	add(t, r.Catalog, "bronze.x", row{"k": int64(1)})
	return r
}

// A run that failed because of its rows or its statement fails again until a
// table changes, so the loop does not repeat it. Anybody can ask for it.
func TestBrokenModelWaitsForAChange(t *testing.T) {
	for name, p := range map[string]*pod{
		"test": {broken: 1, build: func(w http.ResponseWriter, _ string) { _, _ = w.Write([]byte(`{"files":[]}`)) }},
		"statement": {build: func(w http.ResponseWriter, _ string) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"code":"sql","message":"no"}}`))
		}},
	} {
		t.Run(name, func(t *testing.T) {
			r := single(t, laketest.Store(t, nil), p)
			turns := func(want int32) {
				t.Helper()
				for range 5 {
					if runs, err := r.turn(t.Context(), false, nil, false); err != nil || runs["silver.x"].Outcome != Failed || runs["silver.x"].Error == "" {
						t.Fatalf("%+v %v", runs, err)
					}
				}
				if n := p.builds.Load(); n != want {
					t.Fatalf("%d builds, want %d", n, want)
				}
			}
			turns(1)
			add(t, r.Catalog, "bronze.x", row{"k": int64(2)})
			turns(2)
			r.must(t, false, Failed)
			turns(3)
		})
	}
}

// A pod that dies while it builds is not one that sleeps, and it may work the
// next time.
func TestPodDiesDuringABuild(t *testing.T) {
	p := &pod{build: func(http.ResponseWriter, string) { panic(http.ErrAbortHandler) }}
	r := single(t, laketest.Store(t, nil), p)
	for range 2 {
		if runs, err := r.turn(t.Context(), false, nil, false); err != nil || runs["silver.x"].Outcome != Failed || strings.Contains(runs["silver.x"].Error, ErrAsleep.Error()) {
			t.Fatalf("%+v %v", runs, err)
		}
	}
	if n := p.builds.Load(); n != 2 {
		t.Errorf("%d builds, want 2", n)
	}
}

// The store takes the files of a build and then does not give one of them back.
func TestFilesOfAFailedImport(t *testing.T) {
	var refuse atomic.Bool
	url := laketest.Store(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if refuse.Load() && r.Method == http.MethodHead && strings.HasSuffix(r.URL.Path, "/2.parquet") {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			next.ServeHTTP(w, r)
		})
	})
	c := catalog(url)
	list := func() (keys []string) {
		for o, err := range c.S3.List(t.Context(), "lake", "silver/x/data/", "") {
			if err != nil {
				t.Fatal(err)
			}
			keys = append(keys, o.Key)
		}
		return keys
	}
	written := 0
	p := &pod{}
	p.build = func(w http.ResponseWriter, folder string) {
		var data bytes.Buffer
		f, err := parquet.NewWriter(&data, []parquet.Column{{ID: 1, Name: "k", Type: parquet.Long}}, 0)
		if err == nil {
			f.Values[0].Int(1)
			_ = f.EndRows(1)
			_, err = f.Close()
		}
		var files []file
		for i := range 3 {
			name := fmt.Sprintf("%s/%d.parquet", folder, i+1)
			if err == nil {
				_, err = c.S3.Put(t.Context(), "lake", strings.TrimPrefix(name, "s3://lake/"), data.Bytes(), s3.Condition{})
			}
			files = append(files, file{Path: name, Bytes: int64(data.Len()), Rows: 1})
		}
		if err != nil {
			t.Error(err)
		}
		written = len(list())
		_ = json.NewEncoder(w).Encode(map[string]any{"files": files})
	}
	r := single(t, url, p)
	refuse.Store(true)
	r.must(t, false, Failed)
	if left := list(); written != 3 || len(left) != 0 {
		t.Errorf("%d files were written, and %v are left", written, left)
	}
	refuse.Store(false)
	r.must(t, false, Built)
}

// Without the ledger, or before any payment, there is nothing to fail for.
func TestMissingSources(t *testing.T) {
	url := laketest.Store(t, nil)
	r := runner(t, url, laketest.Query(t, url))
	r.must(t, false, Built)
	for _, name := range tables {
		if rows := r.table(t, "from "+name); len(rows) != 0 {
			t.Errorf("%s: %v", name, rows)
		}
	}
	r.must(t, false, Current)
	// Columns that no payment had yet, such as score, are there as nulls.
	add(t, r.Catalog, payments, payment("a", 1, "settled", 100, noon, noon.Add(1500*time.Millisecond)))
	r.must(t, false, Built, Current)
	if got := r.table(t, "select p.score, t.p50_ms, t.payments from silver.payments p, gold.settlement_time t"); !slices.Equal(got, []string{"[null,1500,1]"}) {
		t.Error(got)
	}
}

func TestAsleep(t *testing.T) {
	url := laketest.Store(t, nil)
	r := runner(t, url, "http://127.0.0.1:1")
	add(t, r.Catalog, payments, payment("a", 1, "settled", 100, noon, noon))
	client := r.Query.HTTP
	r.Query.HTTP = &http.Client{Transport: hook(func(req *http.Request) (*http.Response, error) {
		t.Errorf("%s was called while the pod sleeps", req.URL.Path)
		return nil, errors.New("asleep")
	})}
	runs, err := r.Run(t.Context(), false, nil)
	r.Query.HTTP = client
	if err != nil || runs["silver.payments"].Outcome != Waiting || runs["gold.daily_volume"].Outcome != Blocked {
		t.Fatalf("%+v %v", runs, err)
	}
	r.Query.URL = laketest.Query(t, url)
	r.must(t, false, Built)
	if l := r.lineage["gold.daily_volume"]; !slices.Equal(l.Columns["volume"], []string{"silver.payments._deleted", "silver.payments.amount", "silver.payments.currency", "silver.payments.method", "silver.payments.settled_on", "silver.payments.status"}) {
		t.Errorf("lineage of gold.daily_volume.volume: %v", l.Columns["volume"])
	}
	if l := r.lineage["silver.payments"]; !slices.Equal(l.Columns["settled_on"], []string{payments + ".status", payments + ".updated_at"}) || len(l.Rows) != 0 {
		t.Errorf("lineage of silver.payments: %v, rows %v", l.Columns["settled_on"], l.Rows)
	}
}

// custom loads one model over bronze.x.
func custom(t *testing.T, header, sql string) []*Model {
	t.Helper()
	models, err := Load(fstest.MapFS{"models/silver/x.sql": {Data: []byte("-- A test.\n--\n" + header + "\n" + sql)}})
	if err != nil {
		t.Fatal(err)
	}
	return models
}

// A model that changes is built again from the start, and old snapshots keep
// their own columns.
func TestModelChanges(t *testing.T) {
	url := laketest.Store(t, nil)
	r := runner(t, url, laketest.Query(t, url))
	const header = "-- materialized: merge\n-- key: k\n-- version: v\n-- source bronze.x: k VARCHAR, a VARCHAR, _lsn BIGINT"
	r.Models = custom(t, header, "select k, a, _lsn as v from bronze.x")
	add(t, r.Catalog, "bronze.x", row{"k": "one", "a": "1", "_lsn": int64(1)}, row{"k": "two", "a": "2", "_lsn": int64(2)})
	first := r.must(t, false, Built)["silver.x"]

	r = runner(t, url, r.Query.URL)
	r.Models = custom(t, header, "select a::bigint * 10 as a, k, _lsn as v from bronze.x")
	if run := r.must(t, false, Built)["silver.x"]; !run.Full {
		t.Fatalf("%+v", run)
	}
	if got := r.table(t, "select a + 1, k from silver.x order by k"); !slices.Equal(got, []string{`[11,"one"]`, `[21,"two"]`}) {
		t.Error(got)
	}
	rows, err := r.Query.rows(t.Context(), "select a from silver.x order by k", map[string]source{"silver.x": {Snapshot: first.SnapshotID}})
	if err != nil || fmt.Sprint(rows) != "[[1] [2]]" || reflect.TypeOf(rows[0][0]).Kind() != reflect.String {
		t.Error("old snapshot:", rows, err)
	}
}

// Two pods may overlap during a rollout. One of them loses and says so.
func TestTwoRunners(t *testing.T) {
	url := laketest.Store(t, nil)
	query := laketest.Query(t, url)
	a, b := runner(t, url, query), runner(t, url, query)
	add(t, a.Catalog, payments, payment("a", 1, "settled", 100, noon, noon))
	a.must(t, false, Built)
	b.must(t, false, Current)
	add(t, a.Catalog, payments, payment("a", 2, "settled", 200, noon, noon), payment("b", 3, "settled", 1, noon, noon))

	var moved Run
	b.Query.HTTP = &http.Client{Transport: hook(func(req *http.Request) (*http.Response, error) {
		// Everything b read is old by the time it commits.
		if strings.HasSuffix(req.URL.Path, "/v1/build") {
			a.must(t, false, Built, Current)
		}
		return http.DefaultTransport.RoundTrip(req)
	})}
	runs, err := b.Run(t.Context(), false, []string{"silver.payments"})
	if moved = runs["silver.payments"]; err != nil || moved.Outcome != Failed || !strings.Contains(moved.Error, errMoved.Error()) {
		t.Fatalf("%+v %v", moved, err)
	}
	b.must(t, false, Current)
	if got := b.table(t, "select payments, volume from gold.daily_volume"); !slices.Equal(got, []string{"[2,201]"}) {
		t.Error(got)
	}
}

type hook func(*http.Request) (*http.Response, error)

func (h hook) RoundTrip(r *http.Request) (*http.Response, error) { return h(r) }

func TestHeader(t *testing.T) {
	const good = "-- materialized: table\n-- source bronze.x: a BIGINT\n"
	for name, c := range map[string]struct{ files map[string]string }{
		"says how it is stored": {map[string]string{"silver/a": "-- source bronze.x: a BIGINT\nselect a from bronze.x"}},
		"unknown setting":       {map[string]string{"silver/a": good + "-- uniqe: a\nselect a from bronze.x"}},
		"types":                 {map[string]string{"silver/a": "-- materialized: table\nselect a from bronze.x"}},
		"merge needs a key":     {map[string]string{"silver/a": "-- materialized: merge\n-- version: a\n-- source bronze.x: a BIGINT\nselect a from bronze.x"}},
		"has no model":          {map[string]string{"silver/a": "-- materialized: table\nselect a from silver.b"}},
		"depends on itself":     {map[string]string{"silver/a": "-- materialized: table\nselect a from silver.b", "silver/b": "-- materialized: table\nselect a from silver.a"}},
		"not used":              {map[string]string{"silver/a": good + "-- source bronze.y: a BIGINT\nselect a from bronze.x"}},
	} {
		files := fstest.MapFS{}
		for path, text := range c.files {
			files["models/"+path+".sql"] = &fstest.MapFile{Data: []byte(text)}
		}
		if _, err := Load(files); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	models, err := Load(lake.Models)
	if err != nil {
		t.Fatal(err)
	}
	for i, m := range models {
		if m.Description == "" || len(m.Tests) == 0 {
			t.Errorf("%s has no description or no tests", m.Name)
		}
		for _, s := range slices.Concat(m.Sources, m.refers) {
			if !strings.HasPrefix(s, "bronze.") && !slices.ContainsFunc(models[:i], func(o *Model) bool { return o.Name == s }) {
				t.Errorf("%s comes before %s", m.Name, s)
			}
		}
	}
}

func TestStop(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	r := runner(t, laketest.Store(t, nil), "http://127.0.0.1:1")
	done := make(chan struct{})
	go func() { defer close(done); r.Loop(ctx, time.Hour) }()
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal(errors.New("the loop did not stop"))
	}
}
