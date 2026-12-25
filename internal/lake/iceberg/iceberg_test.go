//go:build !js

package iceberg

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/kevinbds/nivek-payments-cluster/internal/lake/laketest"
	"github.com/kevinbds/nivek-payments-cluster/internal/lake/parquet"
	"github.com/kevinbds/nivek-payments-cluster/internal/objectstore/s3"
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

// sweep deletes what no snapshot needs, and returns how many files that were.
func sweep(t *testing.T, tb *Table) int {
	t.Helper()
	if _, err := tb.RemoveOrphans(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	n, err := tb.Purge(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	return n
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
			if _, err := tb.Purge(t.Context(), 0); err != nil {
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
	sweep(t, tb)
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

func TestAdded(t *testing.T) {
	url := laketest.Store(t, nil)
	tb := create(t, catalog(url))
	appendRows(t, tb, 0, 10, day0)
	from := tb.Metadata().Current().Sequence
	added := func() (files, rows int) {
		list, err := tb.Added(t.Context(), tb.Metadata(), from)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range list {
			rows += int(f.Rows)
			if _, err := tb.Open(t.Context(), f.Path); err != nil {
				t.Fatal(err)
			}
		}
		return len(list), rows
	}
	if files, _ := added(); files != 0 {
		t.Fatalf("%d files, and nothing was added", files)
	}
	// More than maxManifests appends, so one of them also merges manifests.
	for i := range int64(20) {
		appendRows(t, tb, 10+i*10, 10, day0+i%3)
	}
	if files, rows := added(); files != 20 || rows != 200 {
		t.Fatalf("%d files with %d rows, want 20 with 200", files, rows)
	}
	// Nothing may get lost when the history does.
	if n, err := tb.CompactTable(t.Context(), Compaction{MinFiles: 2, SmallBytes: 1 << 20, MaxBytes: 1 << 20}); n == 0 || err != nil {
		t.Fatal(n, err)
	}
	if _, err := tb.Expire(t.Context(), 0, 1); err != nil {
		t.Fatal(err)
	}
	if files, rows := added(); files != 3 || rows != 210 {
		t.Fatalf("%d files with %d rows, want the 3 merged ones with all 210", files, rows)
	}

	// Whole manifests are skipped by their number. The answer has to be the one
	// that all entries give, from any point.
	for i := range int64(20) {
		appendRows(t, tb, 210+i*10, 10, day0)
	}
	all, err := tb.Files(t.Context(), tb.Metadata().Current())
	if err != nil {
		t.Fatal(err)
	}
	for from := range tb.Metadata().LastSequence + 1 {
		want := slices.DeleteFunc(slices.Clone(all), func(f DataFile) bool { return f.sequence <= from })
		got, err := tb.Added(t.Context(), tb.Metadata(), from)
		if err != nil || !slices.EqualFunc(got, want, func(a, b DataFile) bool { return a.Path == b.Path }) {
			t.Errorf("%d files after %d, want %d (%v)", len(got), from, len(want), err)
		}
	}
}

// synthetic describes a file that does not exist, with the statistics of a wide
// table.
func synthetic(i int) DataFile {
	info := parquet.Info{Rows: 1, Size: 1000, RowGroups: []int64{4}}
	for id := range 25 {
		info.Columns = append(info.Columns, parquet.ColumnInfo{Column: parquet.Column{ID: id + 1, Type: parquet.String}, Bytes: 40, Values: 1,
			Min: fmt.Appendf(nil, "%032x", i*id), Max: fmt.Appendf(nil, "%032x", i*id+1)})
	}
	return newDataFile(fmt.Sprintf("s3://lake/bronze/t/data/%06d.parquet", i), []any{int64(day0)}, info)
}

// What a commit reads and writes must not grow with the files of the table, or
// the writer runs out of memory one day and then on each start. This table has
// all its files in one manifest, as a merge without a limit leaves it.
func TestLargeTable(t *testing.T) {
	tb := create(t, catalog(laketest.Store(t, nil)))
	const old, more = 1000, 20
	want := map[string]bool{}
	if err := tb.Commit(t.Context(), func(tx *Tx) error {
		id := newSnapshotID()
		w, err := newManifestWriter(tx.Meta.Spec(), tx.Meta.Schema(), id, tx.Meta.LastSequence+1)
		if err != nil {
			return err
		}
		for i := range old {
			f := synthetic(i)
			want[f.Path] = true
			if err := w.add(entry{status: added, file: f}); err != nil {
				return err
			}
		}
		b, m, err := w.close()
		if err != nil {
			return err
		}
		key := tb.prefix + "metadata/one-m0.avro"
		m.path = tb.uri(key)
		return errors.Join(tx.put(key, b), tx.snapshot(id, opAppend, []manifest{m}, nil, nil, nil))
	}); err != nil {
		t.Fatal(err)
	}
	from := tb.Metadata().LastSequence

	allocated := func(f func() error) uint64 {
		t.Helper()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		if err := f(); err != nil {
			t.Fatal(err)
		}
		runtime.ReadMemStats(&after)
		return after.TotalAlloc - before.TotalAlloc
	}
	most := uint64(0)
	for i := range more {
		f := synthetic(old + i)
		want[f.Path] = true
		most = max(most, allocated(func() error {
			return tb.Commit(t.Context(), func(tx *Tx) error { return tx.Append([]DataFile{f}, nil) })
		}))
	}
	if most > 20<<20 {
		t.Errorf("a commit of one file allocated %d MiB", most>>20)
	}
	if n := allocated(func() error {
		files, err := tb.Added(t.Context(), tb.Metadata(), from)
		if len(files) != more {
			t.Errorf("%d files are new, want %d", len(files), more)
		}
		return err
	}); n > 20<<20 {
		t.Errorf("finding the new files allocated %d MiB", n>>20)
	}

	// Taking a file out of the large manifest leaves small ones.
	gone := synthetic(7).Path
	delete(want, gone)
	if err := tb.Commit(t.Context(), func(tx *Tx) error {
		return tx.Overwrite(func(f DataFile) bool { return f.Path == gone }, nil, nil)
	}); err != nil {
		t.Fatal(err)
	}
	list, err := tb.manifests(t.Context(), tb.Metadata().Current())
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range list {
		if m.length > manifestBytes*3/2 {
			t.Errorf("a manifest of %d bytes", m.length)
		}
	}
	files, err := tb.Files(t.Context(), tb.Metadata().Current())
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if !want[f.Path] {
			t.Errorf("%s is there twice, or should not be there", f.Path)
		}
		delete(want, f.Path)
	}
	if len(want) > 0 {
		t.Errorf("%d files are missing", len(want))
	}
	t.Logf("%d MiB for the largest commit, %d manifests", most>>20, len(list))
}

// A version that points into the one before it keeps all of them in memory.
func TestOldVersionsAreFreed(t *testing.T) {
	tb := create(t, catalog(laketest.Store(t, nil)))
	appendRows(t, tb, 0, 1, day0)
	old := weak.Make(&tb.Metadata().Snapshots[0])
	appendRows(t, tb, 1, 1, day0)
	runtime.GC()
	if old.Value() != nil {
		t.Error("the version before the current one is still in memory")
	}
	runtime.KeepAlive(tb)
}

// A manifest with fewer entries than its list says is damaged. Copying what is
// left of it would drop files from the table without a word.
func TestDamagedManifest(t *testing.T) {
	tb := create(t, catalog(laketest.Store(t, nil)))
	if err := tb.Commit(t.Context(), func(tx *Tx) error { return tx.Append([]DataFile{synthetic(0), synthetic(1)}, nil) }); err != nil {
		t.Fatal(err)
	}
	list, err := tb.manifests(t.Context(), tb.Metadata().Current())
	if err != nil {
		t.Fatal(err)
	}
	list[0].files[added]++
	if _, err := tb.Files(t.Context(), tb.Metadata().Current()); err == nil {
		t.Error("nobody noticed that an entry is missing")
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

// Expiry finds every file that only the old snapshots needed, and no other.
func TestExpire(t *testing.T) {
	tb := create(t, catalog(laketest.Store(t, nil)))
	check := func(rows int64) {
		t.Helper()
		for _, s := range tb.Metadata().Snapshots {
			files, err := tb.Files(t.Context(), &s)
			if err != nil {
				t.Fatal(err)
			}
			for _, f := range files {
				if _, err := tb.Open(t.Context(), f.Path); err != nil {
					t.Errorf("snapshot %d: %v", s.Sequence, err)
				}
			}
		}
		checkIDs(t, ids(t, tb), rows)
	}
	n := int64(0)
	for round := range 3 {
		for range maxManifests { // so an append merges manifests, too
			appendRows(t, tb, n*10, 10, day0+n%2)
			n++
		}
		if merged, err := tb.CompactTable(t.Context(), Compaction{MinFiles: 2, SmallBytes: 1 << 20, MaxBytes: 1 << 20}); merged == 0 || err != nil {
			t.Fatal(merged, err)
		}
		keep := 1 + 4*round
		if dropped, err := tb.Expire(t.Context(), 0, keep); dropped == 0 || err != nil {
			t.Fatal(dropped, err)
		}
		if got := len(tb.Metadata().Snapshots); got != keep {
			t.Fatalf("%d snapshots, want %d", got, keep)
		}
		// Files that a query may still read stay for a while.
		if deleted, err := tb.Purge(t.Context(), time.Hour); deleted != 0 || err != nil {
			t.Fatalf("%d files were deleted at once (%v)", deleted, err)
		}
		if deleted, err := tb.Purge(t.Context(), 0); deleted == 0 || err != nil {
			t.Fatal(deleted, err)
		}
		if left := sweep(t, tb); left != 0 {
			t.Errorf("expiry forgot %d files", left)
		}
		check(n * 10)
	}

	// A snapshot is as old as the moment when the next one replaced it. A table
	// that was idle for long has an old version that was current until now.
	if err := tb.Commit(t.Context(), func(tx *Tx) error {
		for i := range tx.Meta.Snapshots {
			tx.Meta.Snapshots[i].TimestampMS -= time.Hour.Milliseconds()
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	idle := tb.Metadata().Current().ID
	appendRows(t, tb, n*10, 10, day0)
	appendRows(t, tb, n*10+10, 10, day0)
	if dropped, err := tb.Expire(t.Context(), time.Minute, 1); dropped == 0 || err != nil {
		t.Fatal(dropped, err)
	}
	if left := tb.Metadata().Snapshots; len(left) != 3 || left[0].ID != idle {
		t.Errorf("%d snapshots are left, and the first is not the one that was current a moment ago", len(left))
	}
}

// Two files look lost because their writer sleeps. It wakes up and commits one
// of them before the purge.
func TestLateCommit(t *testing.T) {
	url := laketest.Store(t, nil)
	tb := create(t, catalog(url))
	sweeper, err := catalog(url).Load(t.Context(), "bronze.t")
	if err != nil {
		t.Fatal(err)
	}
	late, lost := file(t, tb, 0, 10, day0), file(t, tb, 10, 10, day0)
	if n, err := sweeper.RemoveOrphans(t.Context(), 0); n != 2 || err != nil {
		t.Fatal(n, err)
	}
	if err := tb.Commit(t.Context(), func(tx *Tx) error { return tx.Append([]DataFile{late}, nil) }); err != nil {
		t.Fatal(err)
	}
	if n, err := sweeper.Purge(t.Context(), 0); n != 1 || err != nil {
		t.Errorf("%d files were deleted, want 1 (%v)", n, err)
	}
	checkIDs(t, ids(t, tb), 10)
	if _, err := tb.Open(t.Context(), lost.Path); !errors.Is(err, s3.ErrNotFound) {
		t.Errorf("the lost file: %v", err)
	}
}

type slow struct{ http.RoundTripper }

func (s slow) RoundTrip(r *http.Request) (*http.Response, error) {
	time.Sleep(5 * time.Millisecond)
	return s.RoundTripper.RoundTrip(r)
}

// Somebody commits without a pause, and a compaction needs longer than each of
// those commits. It gets its turn.
func TestCompactionAgainstABusyWriter(t *testing.T) {
	url := laketest.Store(t, nil)
	tb := create(t, catalog(url))
	c := catalog(url)
	c.S3.HTTP.Transport = slow{c.S3.HTTP.Transport}
	other, err := c.Load(t.Context(), "bronze.t")
	if err != nil {
		t.Fatal(err)
	}
	var writing sync.Mutex
	var stop atomic.Bool
	var wg sync.WaitGroup
	n := int64(0)
	write := func() {
		writing.Lock()
		defer writing.Unlock()
		appendRows(t, tb, n*10, 10, day0)
		n++
	}
	write()
	write()
	wg.Go(func() {
		for !stop.Load() {
			write()
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	merged, err := other.CompactTable(ctx, Compaction{MinFiles: 2, SmallBytes: 1 << 20, MaxBytes: 1 << 20,
		Cut: func(f func()) { writing.Lock(); defer writing.Unlock(); f() }})
	stop.Store(true)
	wg.Wait()
	if merged == 0 || err != nil {
		t.Errorf("%d files were merged (%v)", merged, err)
	}
	checkIDs(t, ids(t, tb), n*10)
}

// A file has fewer rows than the table says. Merging it would hide that for ever.
func TestCompactionCountsRows(t *testing.T) {
	tb := create(t, catalog(laketest.Store(t, nil)))
	files := []DataFile{file(t, tb, 0, 10, day0), file(t, tb, 10, 10, day0)}
	files[1].Rows++
	if err := tb.Commit(t.Context(), func(tx *Tx) error { return tx.Append(files, nil) }); err != nil {
		t.Fatal(err)
	}
	if n, err := tb.CompactTable(t.Context(), Compaction{MinFiles: 2, SmallBytes: 1 << 20, MaxBytes: 1 << 20}); n != 0 || err == nil {
		t.Errorf("%d files were merged (%v)", n, err)
	}
	checkIDs(t, ids(t, tb), 20)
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
