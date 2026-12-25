//go:build !js

package writer

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/lake/iceberg"
	"github.com/kevinbds/nivek-payments-cluster/internal/lake/laketest"
	"github.com/kevinbds/nivek-payments-cluster/internal/lake/parquet"
	"github.com/kevinbds/nivek-payments-cluster/internal/objectstore/s3"
)

const table = "bronze.t"

func catalog(url string) *iceberg.Catalog {
	return &iceberg.Catalog{S3: laketest.Client(url), Bucket: "lake"}
}

// add commits one file with n ids from first.
func add(t *testing.T, tb *iceberg.Table, first, n, day int64) {
	t.Helper()
	w, err := tb.NewFile(t.Context(), []any{day}, 0)
	if err != nil {
		t.Error(err)
		return
	}
	for i := range n {
		w.Values[0].Int(first + i)
		w.Values[1].Int(day * 24 * time.Hour.Microseconds())
	}
	_ = w.EndRows(int(n))
	f, err := w.Finish()
	if err != nil {
		t.Error(err)
		return
	}
	if err := tb.Commit(t.Context(), func(tx *iceberg.Tx) error { return tx.Append([]iceberg.DataFile{f}, nil) }); err != nil {
		t.Error(err)
	}
}

// ids reads a snapshot and counts how often each id is in it.
func ids(ctx context.Context, tb *iceberg.Table, s *iceberg.Snapshot) (got map[int64]int, files int, err error) {
	list, err := tb.Files(ctx, s)
	if err != nil {
		return nil, 0, err
	}
	got = map[int64]int{}
	for _, f := range list {
		in, err := tb.Open(ctx, f.Path)
		if err != nil {
			return nil, 0, err
		}
		for g := range in.Groups {
			values, err := in.ReadGroup(g)
			if err != nil {
				return nil, 0, err
			}
			for _, id := range values[0].Ints {
				got[id]++
			}
		}
	}
	return got, len(list), nil
}

// objects counts what the store holds for a table, and the size of the largest
// metadata file.
func objects(t *testing.T, c *iceberg.Catalog) (n int, metadata int64) {
	t.Helper()
	for o, err := range c.S3.List(t.Context(), c.Bucket, strings.Replace(table, ".", "/", 1)+"/", "") {
		if err != nil {
			t.Fatal(err)
		}
		if n++; strings.HasSuffix(o.Key, ".metadata.json") {
			metadata = max(metadata, o.Size)
		}
	}
	return n, metadata
}

// A writer commits all the time, two pods maintain the table at once, and
// somebody reads old and new versions of it. Every version has each of its rows
// once, nothing that a reader needs goes away under it, and in the end the
// table is as small as if it had always been.
func TestMaintenance(t *testing.T) {
	url := laketest.Store(t, nil)
	tb, err := catalog(url).Create(t.Context(), table, []iceberg.Field{{Name: "id", Type: parquet.Long}, {Name: "_ts", Type: parquet.TimestampTZ}},
		[]iceberg.PartitionField{{SourceID: 1, Name: "_ts_day", Transform: iceberg.Day}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	const commits, more, rows, keep, grace = 60, 20, 5, 10, 300 * time.Millisecond
	tender := func() *maintenance {
		m := newMaintenance(catalog(url), nil, grace, keep)
		m.compact.MinFiles, m.grace, m.sweep = 4, grace, 0
		return m
	}

	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	var others sync.WaitGroup
	for range 2 {
		others.Go(func() {
			for m := tender(); ctx.Err() == nil; time.Sleep(20 * time.Millisecond) {
				if err := m.run(ctx); err != nil && ctx.Err() == nil {
					t.Error(err)
				}
			}
		})
	}
	read, old := 0, 0
	others.Go(func() {
		tb, err := catalog(url).Load(ctx, table)
		if err != nil {
			t.Error(err)
			return
		}
		for ctx.Err() == nil {
			opened := time.Now()
			if err := tb.Refresh(ctx); err != nil {
				if ctx.Err() == nil {
					t.Error(err)
				}
				return
			}
			m := tb.Metadata()
			if len(m.Snapshots) == 0 {
				continue
			}
			at := 0 // the next one to go
			if read%2 == 0 {
				at = rand.IntN(len(m.Snapshots))
			}
			s := &m.Snapshots[at]
			got, _, err := ids(ctx, tb, s)
			switch {
			case ctx.Err() != nil:
				return
			case errors.Is(err, s3.ErrNotFound) && time.Since(opened) > grace:
				continue // slower than any query may be
			case err != nil:
				t.Errorf("version %d of %d: %v", at, len(m.Snapshots), err)
				return
			}
			for id, times := range got {
				if times != 1 || id >= int64(len(got)) {
					t.Errorf("version %d of %d: id %d of %d is there %d times", at, len(m.Snapshots), id, len(got), times)
					return
				}
			}
			if want := s.Summary["total-records"]; want != fmt.Sprint(len(got)) {
				t.Errorf("version %d of %d has %d rows, want %s", at, len(m.Snapshots), len(got), want)
				return
			}
			if read++; at < len(m.Snapshots)-1 {
				old++
			}
		}
	})
	for i := range int64(commits) {
		add(t, tb, i*rows, rows, 20_000+i%2)
	}
	stop()
	others.Wait()
	if read < 10 || old == 0 {
		t.Errorf("%d versions were read, %d of them old: this shows little", read, old)
	}

	// Both pods are gone, and another one finds what they left. The commits
	// after its first runs replace the versions with the small files.
	m := tender()
	m.maxAge, m.grace, m.orphans = 0, 0, 0
	for i := range int64(more) {
		if err := m.run(t.Context()); err != nil {
			t.Fatal(err)
		}
		add(t, tb, (commits+i)*rows, rows, 20_000)
	}
	if err := m.run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := tb.Refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	got, files, err := ids(t.Context(), tb, tb.Metadata().Current())
	if err != nil {
		t.Fatal(err)
	}
	const all = (commits + more) * rows
	for id := range int64(all) {
		if got[id] != 1 {
			t.Fatalf("id %d is there %d times", id, got[id])
		}
	}
	n, metadata := objects(t, catalog(url))
	snapshots := len(tb.Metadata().Snapshots)
	t.Logf("%d versions read, %d of them old; %d data files, %d snapshots, %d objects, %d bytes of metadata", read, old, files, snapshots, n, metadata)
	// Per day three small files and what they were merged into. Per snapshot a
	// list, a manifest or two and a file or two. And 20 older metadata files.
	if len(got) != all || files > 2*4 || snapshots > keep || n > 20+6*keep || metadata > 1000*(keep+5) {
		t.Errorf("%d rows, %d data files, %d snapshots, %d objects, %d bytes of metadata", len(got), files, snapshots, n, metadata)
	}
}
