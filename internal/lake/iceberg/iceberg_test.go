//go:build !js

package iceberg

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/lake/laketest"
	"github.com/kevinbds/nivek-payments-cluster/internal/lake/parquet"
)

var fields = []Field{{Name: "id", Type: parquet.Long}, {Name: "status", Type: parquet.String}, {Name: "at", Type: parquet.TimestampTZ}}

var byDay = []PartitionField{{SourceID: 2, Name: "at_day", Transform: Day}}

const day0 = 20_000 // 2024-10-04

func catalog(url string) *Catalog { return &Catalog{S3: laketest.Client(url), Bucket: "lake"} }

func create(t *testing.T, c *Catalog) *Table {
	t.Helper()
	tb, err := c.Create(t.Context(), "bronze.t", fields, byDay, nil)
	if err != nil {
		t.Fatal(err)
	}
	return tb
}

// file writes n rows with ids from first, all on one day.
func file(t *testing.T, tb *Table, first, n, day int64) DataFile {
	t.Helper()
	w, err := tb.NewFile(t.Context(), []any{day}, 0)
	if err != nil {
		t.Error(err)
		return DataFile{}
	}
	for i := range n {
		w.Values[0].Int(first + i)
		w.Values[1].Bytes(fmt.Appendf(nil, "status-with-a-long-name-%d", (first+i)%3))
		w.Values[2].Int(day*microsPerDay + i)
		for _, v := range w.Values[3:] {
			v.Null()
		}
	}
	if err := w.EndRows(int(n)); err != nil {
		t.Error(err)
	}
	f, err := w.Finish()
	if err != nil {
		t.Error(err)
	}
	return f
}

func appendRows(t *testing.T, tb *Table, first, n, day int64) {
	t.Helper()
	f := file(t, tb, first, n, day)
	if err := tb.Commit(t.Context(), func(tx *Tx) error { return tx.Append([]DataFile{f}, nil) }); err != nil {
		t.Error(err)
	}
}

// ids reads every row of the current snapshot with our own reader.
func ids(t *testing.T, tb *Table) map[int64]int {
	t.Helper()
	if err := tb.Refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	files, err := tb.Files(t.Context(), tb.Metadata().Current())
	if err != nil {
		t.Fatal(err)
	}
	got := map[int64]int{}
	for _, f := range files {
		in, err := tb.Open(t.Context(), f.Path)
		if err != nil {
			t.Fatal(err)
		}
		for g := range in.Groups {
			values, err := in.ReadGroup(g)
			if err != nil {
				t.Fatal(err)
			}
			for _, id := range values[0].Ints {
				got[id]++
			}
		}
	}
	return got
}

func checkIDs(t *testing.T, got map[int64]int, n int64) {
	t.Helper()
	if int64(len(got)) != n {
		t.Fatalf("%d distinct ids, want %d", len(got), n)
	}
	for id, times := range got {
		if times != 1 || id < 0 || id >= n {
			t.Fatalf("id %d appears %d times", id, times)
		}
	}
}

// Four writers in separate "pods" commit to one table as fast as they can,
// while another compacts it and expires history. Every row must be there
// exactly once, and every reader must see the same thing.
func TestConcurrentWriters(t *testing.T) {
	url := laketest.Store(t, nil)
	create(t, catalog(url))
	const writers, each, rows = 4, 25, 10
	var wg sync.WaitGroup
	var attempts atomic.Int64
	for w := range int64(writers) {
		wg.Go(func() {
			tb, err := catalog(url).Load(t.Context(), "bronze.t")
			if err != nil {
				t.Error(err)
				return
			}
			for i := range int64(each) {
				f := file(t, tb, (w*each+i)*rows, rows, day0+i%2)
				if err := tb.Commit(t.Context(), func(tx *Tx) error { attempts.Add(1); return tx.Append([]DataFile{f}, nil) }); err != nil {
					t.Error(err)
				}
			}
		})
	}
	done := make(chan struct{})
	merged := 0
	var janitor sync.WaitGroup
	janitor.Go(func() {
		tb, err := catalog(url).Load(t.Context(), "bronze.t")
		if err != nil {
			t.Error(err)
			return
		}
		for last := false; !last; {
			select {
			case <-done:
				last = true
			default:
			}
			n, err := tb.CompactTable(t.Context(), Compaction{MinFiles: 4, SmallBytes: 1 << 20, MaxBytes: 1 << 20})
			if err != nil {
				t.Error(err)
			}
			merged += n
			if _, err := tb.Expire(t.Context(), 0, 5); err != nil {
				t.Error(err)
			}
		}
	})
	wg.Wait()
	close(done)
	janitor.Wait()
	if attempts.Load() == writers*each {
		t.Error("no conflict happened, the test proves nothing")
	}
	if merged == 0 {
		t.Error("nothing was compacted")
	}
	tb, err := catalog(url).Load(t.Context(), "bronze.t")
	if err != nil {
		t.Fatal(err)
	}
	checkIDs(t, ids(t, tb), writers*each*rows)
	if n := len(tb.Metadata().Snapshots); n > 5 {
		t.Errorf("%d snapshots after expiry", n)
	}
	t.Logf("%d commits, %d attempts, %d files merged", writers*each, attempts.Load(), merged)

	// What is left in the bucket is what the table needs, or losers' files
	// that a sweep removes without touching anything else.
	if _, err := tb.RemoveOrphans(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	checkIDs(t, ids(t, tb), writers*each*rows)
	var got struct {
		Rows, Distinct, Files, Pruned int
		Total                         string
	}
	laketest.Python(t, url, `
t = table('bronze.t'); a = t.scan().to_arrow()
out({'rows': a.num_rows, 'distinct': pc.count_distinct(a['id']).as_py(), 'files': len(list(t.scan().plan_files())),
     'pruned': len(list(t.scan(row_filter="at >= '2024-10-05T00:00:00+00:00'").plan_files())), 'total': t.current_snapshot().summary['total-records']})`, &got)
	if got.Rows != writers*each*rows || got.Distinct != got.Rows || got.Total != fmt.Sprint(got.Rows) || got.Pruned == 0 || got.Pruned >= got.Files {
		t.Fatalf("pyiceberg: %+v", got)
	}
}

// The connection dies right after the pointer moved, so the writer does not
// know that it won. Committing again would duplicate the rows.
func TestLostAnswer(t *testing.T) {
	var lose atomic.Int32
	url := laketest.Store(t, func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "version-hint.text") && lose.Load() > 0 {
				if lose.Add(-1)%2 == 0 { // every other time the request does not even arrive
					h.ServeHTTP(httptest.NewRecorder(), r)
				}
				conn, _, _ := w.(http.Hijacker).Hijack()
				_ = conn.(*net.TCPConn).SetLinger(0)
				_ = conn.Close()
				return
			}
			h.ServeHTTP(w, r)
		})
	})
	tb := create(t, catalog(url))
	for i := range int64(10) {
		lose.Store(int32(i % 4))
		appendRows(t, tb, i*5, 5, day0)
	}
	checkIDs(t, ids(t, tb), 50)
	if n := len(tb.Metadata().Snapshots); n != 10 {
		t.Fatalf("%d snapshots for 10 appends", n)
	}
}

func TestSchemaEvolution(t *testing.T) {
	url := laketest.Store(t, nil)
	tb := create(t, catalog(url))
	appendRows(t, tb, 0, 100, day0)
	// Two pods find the same new column at the same time.
	other, err := catalog(url).Load(t.Context(), "bronze.t")
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range []*Table{tb, other} {
		if err := h.Commit(t.Context(), func(tx *Tx) error {
			return tx.AddColumns([]Field{{Name: "amount", Type: parquet.Long}, {Name: "score", Type: parquet.Double}})
		}); err != nil {
			t.Fatal(err)
		}
	}
	if got := other.Metadata(); got.LastColumnID != 5 || len(got.Schemas) != 2 {
		t.Fatalf("last column %d, %d schemas", got.LastColumnID, len(got.Schemas))
	}
	err = tb.Commit(t.Context(), func(tx *Tx) error { return tx.AddColumns([]Field{{Name: "amount", Type: parquet.String}}) })
	if err == nil {
		t.Fatal("a column changed its type")
	}
	w, err := other.NewFile(t.Context(), []any{int64(day0)}, 0)
	if err != nil {
		t.Fatal(err)
	}
	w.Values[0].Int(100)
	w.Values[1].Null()
	w.Values[2].Int(day0 * microsPerDay)
	w.Values[3].Int(1999)
	w.Values[4].Float(0.25)
	_ = w.EndRows(1)
	f, err := w.Finish()
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Commit(t.Context(), func(tx *Tx) error { return tx.Append([]DataFile{f}, nil) }); err != nil {
		t.Fatal(err)
	}
	// Compaction joins a file that has the columns and one that does not.
	if n, err := other.CompactTable(t.Context(), Compaction{MinFiles: 2, SmallBytes: 1 << 20, MaxBytes: 1 << 20}); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	checkIDs(t, ids(t, other), 101)
	var got struct {
		Amount, Before []any
		Columns        []string
		Nulls          int
	}
	laketest.Python(t, url, `
t = table('bronze.t'); a = t.scan().to_arrow(); old = t.scan(snapshot_id=t.snapshots()[0].snapshot_id).to_arrow()
out({'amount': a.filter(pc.equal(a['id'], 100))['amount'].to_pylist(), 'nulls': a['amount'].null_count, 'columns': [f.name for f in t.schema().fields], 'before': [old.num_rows, old.num_columns]})`, &got)
	if fmt.Sprint(got) != "{[1999] [100 3] [id status at amount score] 100}" {
		t.Fatalf("pyiceberg: %v", got)
	}
}

func TestSince(t *testing.T) {
	url := laketest.Store(t, nil)
	tb := create(t, catalog(url))
	appendRows(t, tb, 0, 10, day0)
	from := tb.Metadata().Current().ID
	// More than maxManifests appends, so one of them also merges manifests.
	for i := range int64(20) {
		appendRows(t, tb, 10+i*10, 10, day0+i%3)
	}
	if n, err := tb.CompactTable(t.Context(), Compaction{MinFiles: 2, SmallBytes: 1 << 20, MaxBytes: 1 << 20}); n == 0 || err != nil {
		t.Fatal(n, err)
	}
	if err := tb.Commit(t.Context(), func(tx *Tx) error {
		return tx.Overwrite(func(f DataFile) bool { return f.Partition[0] == int64(day0+1) }, nil, nil)
	}); err != nil {
		t.Fatal(err)
	}
	changes, ok, err := tb.Since(t.Context(), tb.Metadata(), from)
	if err != nil || !ok || len(changes) != 21 {
		t.Fatalf("%d changes, ok %v, %v", len(changes), ok, err)
	}
	for i, c := range changes[:20] {
		if len(c.Added) != 1 || len(c.Removed) != 0 || c.Added[0].Rows != 10 {
			t.Fatalf("change %d: %+v", i, c)
		}
		// The file must still be readable after compaction.
		if _, err := tb.Open(t.Context(), c.Added[0].Path); err != nil {
			t.Fatal(err)
		}
	}
	if len(changes[20].Removed) == 0 {
		t.Fatal("the removed partition is missing")
	}
	if _, err := tb.Expire(t.Context(), 0, 3); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := tb.Since(t.Context(), tb.Metadata(), from); ok || err != nil {
		t.Fatalf("history was expired, but Since says ok (%v)", err)
	}
}

func TestCreateRace(t *testing.T) {
	url := laketest.Store(t, nil)
	var wg sync.WaitGroup
	uuids := make([]string, 8)
	for i := range uuids {
		wg.Go(func() {
			tb, err := catalog(url).LoadOrCreate(t.Context(), "gold.x", fields, nil, nil)
			if err != nil {
				t.Error(err)
				return
			}
			uuids[i] = tb.Metadata().UUID
		})
	}
	wg.Wait()
	for _, u := range uuids {
		if u != uuids[0] {
			t.Fatal("two pods hold different tables")
		}
	}
	names, err := catalog(url).List(t.Context())
	if err != nil || fmt.Sprint(names) != "[gold.x]" {
		t.Fatal(names, err)
	}
	if _, err := catalog(url).Load(t.Context(), "gold.y"); !errors.Is(err, ErrNoTable) {
		t.Fatal(err)
	}
}

func TestCommitStopsWithContext(t *testing.T) {
	url := laketest.Store(t, func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut && r.Header.Get("If-Match") != "" {
				w.WriteHeader(http.StatusPreconditionFailed) // always loses
				return
			}
			h.ServeHTTP(w, r)
		})
	})
	tb := create(t, catalog(url))
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	if err := tb.Commit(ctx, func(tx *Tx) error { return tx.Append(nil, nil) }); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

// Two pods chose the same small files. The second one to finish must throw its
// work away, or every row would be there twice.
func TestTwoCompactors(t *testing.T) {
	url := laketest.Store(t, nil)
	tb := create(t, catalog(url))
	for i := range int64(4) {
		appendRows(t, tb, i*10, 10, day0)
	}
	slow, err := catalog(url).Load(t.Context(), "bronze.t")
	if err != nil {
		t.Fatal(err)
	}
	files, err := slow.Files(t.Context(), slow.Metadata().Current())
	if err != nil {
		t.Fatal(err)
	}
	merged, err := slow.merge(t.Context(), files)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := tb.CompactTable(t.Context(), Compaction{MinFiles: 2, SmallBytes: 1 << 20, MaxBytes: 1 << 20}); n != 3 || err != nil {
		t.Fatal(n, err)
	}
	if err := slow.Commit(t.Context(), func(tx *Tx) error { return tx.Compact(files, []DataFile{merged}, nil) }); !errors.Is(err, errGone) {
		t.Fatalf("the late compaction was accepted: %v", err)
	}
	checkIDs(t, ids(t, slow), 40)
}
