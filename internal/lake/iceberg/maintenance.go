package iceberg

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/lake/parquet"
)

// Compaction merges small files. Queries open fewer files and statistics stay
// useful, at the cost of writing the rows once more.
type Compaction struct {
	MinFiles   int   // do nothing below this many small files in a partition
	SmallBytes int64 // a file under this size is small
	MaxBytes   int64 // compressed input of one run, which bounds its cost

	// Cut runs f while this process commits nothing else to the table. In a
	// table with thousands of files the commit of a compaction takes longer
	// than the pause between two others, and would lose to them for ever.
	Cut func(f func())
}

// CompactTable merges small files, one partition per commit. It returns how
// many files disappeared. Losing the race to another pod is not an error.
func (t *Table) CompactTable(ctx context.Context, opt Compaction) (int, error) {
	if err := t.Refresh(ctx); err != nil {
		return 0, err
	}
	files, err := t.Files(ctx, t.Metadata().Current())
	if err != nil {
		return 0, err
	}
	groups := map[string][]DataFile{}
	for _, f := range files {
		if f.Size < opt.SmallBytes {
			key := ""
			for _, p := range f.Partition {
				key += partitionText(p) + "/"
			}
			groups[key] = append(groups[key], f)
		}
	}
	cut := opt.Cut
	if cut == nil {
		cut = func(f func()) { f() }
	}
	merged := 0
	for _, group := range groups {
		if len(group) < opt.MinFiles {
			continue
		}
		slices.SortFunc(group, func(a, b DataFile) int { return cmp.Compare(a.sequence, b.sequence) })
		size, n := int64(0), 0
		for n < len(group) && (n < 2 || size+group[n].Size <= opt.MaxBytes) {
			size += group[n].Size
			n++
		}
		group = group[:n]
		file, err := t.merge(ctx, group)
		if err != nil {
			return merged, err
		}
		cut(func() {
			// The table went on during the merge, so the first attempt would be in vain.
			if err = t.Refresh(ctx); err == nil {
				err = t.Commit(ctx, func(tx *Tx) error { return tx.Compact(group, []DataFile{file}, nil) })
			}
		})
		if errors.Is(err, errGone) {
			// Another pod did it. Our file is most likely garbage, but after an
			// unknown outcome it may be in the table: RemoveOrphans can tell.
			continue
		}
		if err != nil {
			// The commit may have happened: the file is left to RemoveOrphans.
			return merged, err
		}
		merged += len(group) - 1
	}
	return merged, nil
}

// mergeGroup is smaller than the row groups of other files, because the pod
// does nothing else while it compresses one.
const mergeGroup = 4 << 20

// merge copies rows one row group at a time. Columns are matched by id, and
// one that a file does not have is null.
func (t *Table) merge(ctx context.Context, files []DataFile) (out DataFile, err error) {
	w, err := t.NewFile(ctx, files[0].Partition, mergeGroup)
	if err != nil {
		return DataFile{}, err
	}
	defer func() {
		if err != nil {
			w.Abort()
		}
	}()
	columns, rows := t.Metadata().Schema().Columns(), int64(0)
	for _, f := range files {
		rows += f.Rows
		b, _, err := t.c.S3.Get(ctx, t.c.Bucket, t.key(f.Path)) // whole, because it is small
		if err != nil {
			return DataFile{}, err
		}
		in, err := parquet.Open(func(off, n int64) ([]byte, error) { return b[off : off+n], nil }, int64(len(b)))
		if err != nil {
			return DataFile{}, fmt.Errorf("%s: %w", f.Path, err)
		}
		for g := range in.Groups {
			values, err := in.ReadGroup(g)
			if err != nil {
				return DataFile{}, fmt.Errorf("%s: %w", f.Path, err)
			}
			n := values[0].Rows()
			for i, c := range columns {
				k := slices.IndexFunc(in.Columns, func(x parquet.Column) bool { return x.ID == c.ID })
				if k < 0 {
					for range n {
						w.Values[i].Null()
					}
					continue
				}
				if in.Columns[k].Type != c.Type {
					return DataFile{}, fmt.Errorf("%s: column %s is %s, not %s", f.Path, c.Name, in.Columns[k].Type, c.Type)
				}
				w.Values[i].Append(values[k], 0, n)
			}
			if err := w.EndRows(n); err != nil {
				return DataFile{}, err
			}
		}
	}
	// The commit removes the old files, so this is the last chance to notice.
	if w.Rows() != rows {
		return DataFile{}, fmt.Errorf("the files have %d rows, and the table says %d", w.Rows(), rows)
	}
	return w.Finish()
}

// MaxExpired is how many snapshots one call of Expire drops. A table that was
// never cleaned may have thousands, and each one is a request or more.
const MaxExpired = 500

// Expire drops snapshots that were replaced at least maxAge ago, always
// keeping the last ones, and retires the files that only they needed. Time
// travel reaches as far back as the oldest snapshot kept.
func (t *Table) Expire(ctx context.Context, maxAge time.Duration, keep int) (int, error) {
	var gone []Snapshot
	var first Snapshot // the oldest one that stays
	// Once for all attempts. When the answer to one is lost, it may turn out to
	// be the one that counts, and gone has to be what it dropped.
	limit := time.Now().Add(-maxAge).UnixMilli()
	if err := t.Commit(ctx, func(tx *Tx) error {
		all := tx.Meta.Snapshots
		// Snapshots are linear, so the ones to keep are a suffix. What counts is
		// the age of the next one: until then this was the current version, and
		// somebody may have started to read it.
		cut := 0
		for cut < min(len(all)-max(keep, 1), MaxExpired) && all[cut+1].TimestampMS <= limit {
			cut++
		}
		if gone = slices.Clone(all[:cut]); cut == 0 {
			return ErrNothing
		}
		first = all[cut]
		tx.Meta.Snapshots = all[cut:]
		tx.Meta.SnapshotLog = slices.DeleteFunc(tx.Meta.SnapshotLog, func(l snapshotLog) bool {
			return slices.ContainsFunc(gone, func(s Snapshot) bool { return s.ID == l.SnapshotID })
		})
		return nil
	}); err != nil || len(gone) == 0 {
		return 0, err
	}
	// Only now that the commit is public can files go. A crash from here on
	// leaves orphans, which RemoveOrphans finds.
	keys, err := t.unneeded(ctx, gone, first)
	t.retire(keys, false)
	return len(gone), err
}

// unneeded lists the files of expired snapshots that first, the oldest one
// that stays, does not have. A file that left the table never comes back, so
// no later snapshot has them either.
func (t *Table) unneeded(ctx context.Context, gone []Snapshot, first Snapshot) ([]string, error) {
	list, err := t.manifests(ctx, &first)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for _, m := range list {
		seen[m.path] = true
	}
	var keys []string
	for _, s := range append(gone, first) {
		if list, err = t.manifests(ctx, &s); err != nil {
			return keys, err
		}
		for _, m := range list {
			// The snapshot that removes a data file says so in a manifest of its own.
			if m.snapshot == s.ID && m.files[deleted] > 0 {
				if err := t.each(ctx, m, func(e entry) error {
					if e.status == deleted {
						keys = append(keys, t.key(e.file.Path))
					}
					return nil
				}); err != nil {
					return keys, err
				}
			}
			if !seen[m.path] {
				seen[m.path] = true
				keys = append(keys, t.key(m.path))
			}
		}
		if s.ID != first.ID {
			keys = append(keys, t.key(s.ManifestList))
		}
	}
	return keys, nil
}

// retired is a file that waits for Purge.
type retired struct {
	since  time.Time
	orphan bool // nobody knows if its writer is gone
}

// retire marks files that no version needs. They stay until Purge, because a
// query may be reading them.
func (t *Table) retire(keys []string, orphan bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.retired == nil {
		t.retired = map[string]retired{}
	}
	for _, k := range keys {
		if _, ok := t.retired[k]; !ok {
			t.retired[k] = retired{time.Now(), orphan}
		}
	}
}

// Purge deletes the files that Expire and RemoveOrphans of this handle retired
// at least grace ago, which must be longer than any query. A handle that is
// lost before that leaves orphans.
func (t *Table) Purge(ctx context.Context, grace time.Duration) (int, error) {
	t.mu.Lock()
	var keys []string
	orphans := false
	for k, r := range t.retired {
		if time.Since(r.since) >= grace {
			keys, orphans = append(keys, k), orphans || r.orphan
		}
	}
	t.mu.Unlock()
	var used map[string]bool
	if orphans {
		// A computer that slept between the upload of a file and its commit
		// makes the file look old, and wakes up both writer and sweeper.
		var err error
		if used, err = t.reachable(ctx); err != nil {
			return 0, err
		}
	}
	deleted := 0
	for _, k := range keys {
		if !used[k] {
			if err := t.c.S3.Delete(ctx, t.c.Bucket, k); err != nil {
				return deleted, err
			}
			deleted++
		}
		t.mu.Lock()
		delete(t.retired, k)
		t.mu.Unlock()
	}
	return deleted, nil
}

// reachable is every file that the current version of the table needs.
func (t *Table) reachable(ctx context.Context) (map[string]bool, error) {
	if err := t.Refresh(ctx); err != nil {
		return nil, err
	}
	now := t.current()
	keys := map[string]bool{t.metadataKey(now.file): true}
	for _, l := range now.meta.MetadataLog {
		keys[t.key(l.File)] = true
	}
	for i := range now.meta.Snapshots {
		s := &now.meta.Snapshots[i]
		keys[t.key(s.ManifestList)] = true
		list, err := t.manifests(ctx, s)
		if err != nil {
			return nil, err
		}
		for _, mf := range list {
			if keys[t.key(mf.path)] {
				continue
			}
			keys[t.key(mf.path)] = true
			if err := t.each(ctx, mf, func(e entry) error {
				if e.status != deleted {
					keys[t.key(e.file.Path)] = true
				}
				return nil
			}); err != nil {
				return nil, err
			}
		}
	}
	return keys, nil
}

// RemoveOrphans retires files that no snapshot references. minAge protects
// the ones of writers that are still working.
func (t *Table) RemoveOrphans(ctx context.Context, minAge time.Duration) (int, error) {
	// List first: a file published after the listing is not in it.
	var old []string
	limit := time.Now().Add(-minAge)
	for o, err := range t.c.S3.List(ctx, t.c.Bucket, t.prefix, "") {
		if err != nil {
			return 0, err
		}
		if o.LastModified.Before(limit) && o.Key != t.prefix+pointer {
			old = append(old, o.Key)
		}
	}
	used, err := t.reachable(ctx)
	if err != nil {
		return 0, err
	}
	orphans := slices.DeleteFunc(old, func(k string) bool { return used[k] || !strings.HasPrefix(k, t.prefix) })
	t.retire(orphans, true)
	return len(orphans), nil
}
