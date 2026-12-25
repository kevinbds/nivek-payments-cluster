package objectstore

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
)

// record is one line of the journal. Exactly one group of fields is set.
type record struct {
	// From is for records that share a write: the byte where it began. This
	// version writes them one by one and has no use for it.
	From int64 `json:"from,omitempty"`

	Bucket string `json:"b,omitempty"`

	Put    *Object `json:"put,omitempty"`
	Delete string  `json:"del,omitempty"`

	MakeBucket bool `json:"mkb,omitempty"`
	DropBucket bool `json:"rmb,omitempty"`

	Upload *upload `json:"up,omitempty"`   // multipart upload started
	Part   *part   `json:"part,omitempty"` // part stored
	End    string  `json:"end,omitempty"`  // upload finished or aborted

	UploadID string `json:"uid,omitempty"`
}

// journal is an append-only file of checksummed lines. A line that reached the
// disk is a commit; everything else in the store can be rebuilt or thrown away.
type journal struct {
	path string
	f    interface { // an *os.File, or one that fails in the tests
		io.WriterAt
		io.Closer
		Truncate(size int64) error
		Sync() error
	}
	size int64
	last []byte // the last whole line, until trim
	// broken is set when the file may hold something we did not mean to keep.
	// Nothing is written after that: only a restart, which rereads it, helps.
	broken error
	failed chan error // gets the reason, once
}

var (
	errCorrupt = errors.New("journal is corrupt")
	errUnknown = errors.New("journal has a line that this version does not understand, a newer one may have written it")
	// errUncertain comes with a write that the next Open may find or not.
	errUncertain = errors.New("journal may hold this write or not")
)

// openJournal replays every record. A line cut short by a crash stays in the
// file until trim, so that nothing changes if the store refuses to open.
func openJournal(path string, apply func(record) error) (*journal, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	j := &journal{path: path, f: f, failed: make(chan error, 1)}
	r := bufio.NewReaderSize(f, 64<<10)
	for {
		line, err := r.ReadBytes('\n')
		if err != nil && err != io.EOF {
			_ = f.Close()
			return nil, err
		}
		if len(line) == 0 {
			break
		}
		rec, whole, err := decodeLine(line)
		if err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("%w (byte %d: %w)", errUnknown, j.size, err)
		}
		if !whole {
			// Only the last write can be torn. Damage before that is not a
			// crash, and guessing would lose objects silently.
			if _, more := r.Peek(1); more == nil {
				_ = f.Close()
				return nil, fmt.Errorf("%w at byte %d", errCorrupt, j.size)
			}
			break
		}
		if err := apply(rec); err != nil {
			_ = f.Close()
			return nil, err
		}
		j.size += int64(len(line))
		j.last = line
	}
	return j, nil
}

// trim makes the journal durable as it was read. After a failed fsync Linux
// keeps the line in memory and takes it for written, so that it can be read but
// is not on the disk, and only writing it again gives Sync something to do.
func (j *journal) trim() error {
	_, err := j.f.WriteAt(j.last, j.size-int64(len(j.last)))
	j.last = nil
	return errors.Join(err, j.f.Truncate(j.size), j.f.Sync(), syncDir(filepath.Dir(j.path)))
}

func encodeLine(rec record) ([]byte, error) {
	b, err := json.Marshal(rec)
	if err != nil {
		return nil, err
	}
	return fmt.Appendf(nil, "%08x %s\n", crc32.ChecksumIEEE(b), b), nil
}

// decodeLine tells a line that a crash cut short, which is not whole, from one
// that was written as it is and means something else.
func decodeLine(line []byte) (rec record, whole bool, err error) {
	line, ended := bytes.CutSuffix(line, []byte("\n"))
	sum, body, found := bytes.Cut(line, []byte(" "))
	if !ended || !found {
		return rec, false, nil
	}
	want, err := strconv.ParseUint(string(sum), 16, 32)
	if err != nil || uint32(want) != crc32.ChecksumIEEE(body) {
		return rec, false, nil
	}
	d := json.NewDecoder(bytes.NewReader(body))
	d.DisallowUnknownFields()
	if err := d.Decode(&rec); err != nil {
		return rec, true, err
	}
	if rec.Put == nil && rec.Delete == "" && !rec.MakeBucket && !rec.DropBucket && rec.Upload == nil && rec.Part == nil && rec.End == "" {
		return rec, true, errors.New("no operation")
	}
	return rec, true, nil
}

// append returns after the record is on disk. With errUncertain it may be there
// too, and any other error means that it is not.
func (j *journal) append(rec record) error {
	if j.broken != nil {
		return j.broken
	}
	line, err := encodeLine(rec)
	if err != nil {
		return err
	}
	if _, err := j.f.WriteAt(line, j.size); err != nil {
		if undo := j.f.Truncate(j.size); undo != nil {
			return j.fail(errors.Join(err, undo))
		}
		return err
	}
	if err := j.f.Sync(); err != nil {
		// After a failed fsync nobody knows what the disk holds.
		return j.fail(err)
	}
	j.size += int64(len(line))
	return nil
}

func (j *journal) fail(err error) error {
	j.broken = fmt.Errorf("journal is read-only: %w", err)
	j.failed <- j.broken
	return fmt.Errorf("%w: %w", errUncertain, err)
}

// rewrite replaces the file with only the records given.
func (j *journal) rewrite(records func(yield func(record) bool)) error {
	if j.broken != nil {
		return j.broken
	}
	tmp := j.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	w := bufio.NewWriterSize(f, 64<<10)
	var size int64
	for rec := range records {
		line, e := encodeLine(rec)
		if e == nil {
			_, e = w.Write(line)
		}
		if e != nil {
			err = e
			break
		}
		size += int64(len(line))
	}
	err = errors.Join(err, w.Flush(), f.Sync())
	if err == nil {
		err = os.Rename(tmp, j.path)
	}
	if err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	old := j.f
	j.f, j.size = f, size
	_ = old.Close()
	return syncDir(filepath.Dir(j.path))
}

func (j *journal) close() error { return j.f.Close() }

// syncDir makes a created or renamed file name durable. Browser file systems
// have no such operation and commit names together with the file.
func syncDir(dir string) error {
	if runtime.GOOS == "js" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}
