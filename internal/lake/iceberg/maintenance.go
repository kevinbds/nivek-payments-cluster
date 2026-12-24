package iceberg

import (
	"cmp"
	"context"
	"errors"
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
		err = t.Commit(ctx, func(tx *Tx) error { return tx.Compact(group, []DataFile{file}, nil) })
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

// merge copies rows one row group at a time. Columns are matched by id, and
// one that a file does not have is null.
func (t *Table) merge(ctx context.Context, files []DataFile) (DataFile, error) {
	w, err := t.NewFile(ctx, files[0].Partition, 0)
	if err != nil {
		return DataFile{}, err
	}
	columns := t.Metadata().Schema().Columns()
	for _, f := range files {
		in, err := t.Open(ctx, f.Path)
		if err != nil {
			w.Abort()
			return DataFile{}, err
		}
		for g := range in.Groups {
			values, err := in.ReadGroup(g)
			if err != nil {
				w.Abort()
				return DataFile{}, err
			}
			rows := values[0].Rows()
			for i, c := range columns {
				k := slices.IndexFunc(in.Columns, func(x parquet.Column) bool { return x.ID == c.ID })
				if k >= 0 {
					w.Values[i].Append(values[k], 0, rows)
					continue
				}
				for range rows {
					w.Values[i].Null()
				}
			}
			if err := w.EndRows(rows); err != nil {
				w.Abort()
				return DataFile{}, err
			}
		}
	}
	return w.Finish()
}

// Expire drops snapshots older than maxAge, always keeping the last ones, and
// deletes the files that only they needed. Time travel reaches as far back as
// the oldest snapshot kept.
func (t *Table) Expire(ctx context.Context, maxAge time.Duration, keep int) (int, error) {
	var gone []Snapshot
	var before *Metadata
	err := t.Commit(ctx, func(tx *Tx) error {
		gone, before = nil, tx.base.meta
		limit := time.Now().Add(-maxAge).UnixMilli()
		// Snapshots are linear, so the ones to keep are a suffix.
		cut := 0
		for cut < len(tx.Meta.Snapshots)-max(keep, 1) && tx.Meta.Snapshots[cut].TimestampMS < limit {
			cut++
		}
		if cut == 0 {
			return ErrNothing
		}
		gone = slices.Clone(tx.Meta.Snapshots[:cut])
		tx.Meta.Snapshots = tx.Meta.Snapshots[cut:]
		tx.Meta.SnapshotLog = slices.DeleteFunc(tx.Meta.SnapshotLog, func(l snapshotLog) bool {
			return slices.ContainsFunc(gone, func(s Snapshot) bool { return s.ID == l.SnapshotID })
		})
		return nil
	})
	if err != nil || len(gone) == 0 {
		return 0, err
	}
	// Only now that the commit is public can files go. A crash from here on
	// leaves orphans, which RemoveOrphans finds.
	used, err := t.reachable(ctx, t.Metadata())
	if err != nil {
		return len(gone), err
	}
	var keys []string
	old := *before
	old.Snapshots = gone
	unused, err := t.reachable(ctx, &old)
	if err != nil {
		return len(gone), err
	}
	for k := range unused {
		if !used[k] {
			keys = append(keys, k)
		}
	}
	t.remove(ctx, keys)
	return len(gone), nil
}

// reachable is every file that the snapshots of a version need.
func (t *Table) reachable(ctx context.Context, m *Metadata) (map[string]bool, error) {
	keys := map[string]bool{}
	for i := range m.Snapshots {
		s := &m.Snapshots[i]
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
			entries, err := t.entries(ctx, mf)
			if err != nil {
				return nil, err
			}
			for _, e := range entries {
				if e.status != deleted {
					keys[t.key(e.file.Path)] = true
				}
			}
		}
	}
	return keys, nil
}

// RemoveOrphans deletes files that no snapshot references. minAge protects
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
	if err := t.Refresh(ctx); err != nil {
		return 0, err
	}
	s := t.current()
	used, err := t.reachable(ctx, s.meta)
	if err != nil {
		return 0, err
	}
	used[t.metadataKey(s.file)] = true
	for _, l := range s.meta.MetadataLog {
		used[t.key(l.File)] = true
	}
	orphans := slices.DeleteFunc(old, func(k string) bool { return used[k] || !strings.HasPrefix(k, t.prefix) })
	t.remove(ctx, orphans)
	return len(orphans), nil
}
