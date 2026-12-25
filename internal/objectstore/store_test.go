//go:build !js

package objectstore

import (
	"bufio"
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func open(t *testing.T, dir string) *Store {
	t.Helper()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.CreateBucket("lake"); err != nil {
		t.Fatal(err)
	}
	return s
}

func put(t *testing.T, s *Store, key, body string) *Object {
	t.Helper()
	o, err := s.Put(t.Context(), "lake", key, "", strings.NewReader(body), Condition{})
	if err != nil {
		t.Fatal(err)
	}
	return o
}

func content(t *testing.T, s *Store, key string) string {
	t.Helper()
	_, r, err := s.Get("lake", key)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	b, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func blobs(t *testing.T, dir string) int {
	t.Helper()
	files, err := os.ReadDir(filepath.Join(dir, "blobs"))
	if err != nil {
		t.Fatal(err)
	}
	return len(files)
}

func TestReaderKeepsItsVersion(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	put(t, s, "k", "first")
	_, r, err := s.Get("lake", "k")
	if err != nil {
		t.Fatal(err)
	}
	put(t, s, "k", "second")
	if err := s.Delete("lake", "k", Condition{}); err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(r)
	if err != nil || string(b) != "first" {
		t.Fatalf("got %q, %v", b, err)
	}
	if n := blobs(t, dir); n != 1 {
		t.Fatalf("%d blobs while one is being read, want 1", n)
	}
	_ = r.Close()
	if n := blobs(t, dir); n != 0 {
		t.Fatalf("%d blobs left after the last reader closed", n)
	}
}

// A crash can cut the last journal line at any byte. Whatever the cut, the
// objects committed before it are intact and nothing half written shows up.
func TestTornJournal(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	put(t, s, "a", "one")
	path := filepath.Join(dir, "index.log")
	before, _ := os.ReadFile(path)
	put(t, s, "b", "two")
	_ = s.Close()
	after, _ := os.ReadFile(path)
	for cut := len(before); cut < len(after); cut++ {
		if err := os.WriteFile(path, after[:cut], 0o644); err != nil {
			t.Fatal(err)
		}
		s, err := Open(dir)
		if err != nil {
			t.Fatalf("cut at %d: %v", cut, err)
		}
		if got := content(t, s, "a"); got != "one" {
			t.Fatalf("cut at %d: a = %q", cut, got)
		}
		if _, err := s.Stat("lake", "b"); !errors.Is(err, ErrNoSuchKey) {
			t.Fatalf("cut at %d: b should not exist: %v", cut, err)
		}
		_ = s.Close()
	}
	// The blob of b was an orphan and the first recovery removed it.
	if n := blobs(t, dir); n != 1 {
		t.Fatalf("%d blobs, want 1", n)
	}
	// Damage in the middle is not a crash: refuse to guess.
	bad := bytes.Clone(after)
	bad[len(before)/2] ^= 1
	_ = os.WriteFile(path, bad, 0o644)
	if _, err := Open(dir); !errors.Is(err, errCorrupt) {
		t.Fatalf("want a corruption error, got %v", err)
	}
}

// What the store cannot read may be all that is left of somebody's data, so it
// refuses to start and changes nothing.
func TestRefusesToForget(t *testing.T) {
	line := func(body string) string { return fmt.Sprintf("%08x %s\n", crc32.ChecksumIEEE([]byte(body)), body) }
	dir := t.TempDir()
	s := open(t, dir)
	put(t, s, "a", "one")
	put(t, s, "b", "two")
	_ = s.Close()
	path := filepath.Join(dir, "index.log")
	good, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	object := strings.SplitAfter(string(good), "\n")[1][9:]
	for name, c := range map[string]struct {
		index string
		want  error
	}{
		"an operation of the future":              {string(good) + line(`{"b":"lake","link":{"k":"c"}}`), errUnknown},
		"the same, with more after it":            {string(good) + line(`{"link":{"k":"c"}}`) + line(object[:len(object)-1]), errUnknown},
		"an object with a new field":              {string(good) + line(strings.Replace(object[:len(object)-1], `"k":`, `"zstd":true,"k":`, 1)), errUnknown},
		"a field with another type":               {string(good) + line(`{"b":"lake","del":["a","b"]}`), errUnknown},
		"nothing to do":                           {string(good) + line(`{"b":"lake"}`), errUnknown},
		"an empty journal":                        {"", errCorrupt},
		"a journal of another kind":               {"SQLite format 3\x00", errCorrupt},
		"records that share a write are the same": {string(good) + line(`{"from":9,"b":"lake","del":"a"}`), nil},
	} {
		dir := t.TempDir()
		if err := errors.Join(os.CopyFS(filepath.Join(dir, "blobs"), os.DirFS(filepath.Join(filepath.Dir(path), "blobs"))), os.WriteFile(filepath.Join(dir, "index.log"), []byte(c.index), 0o644)); err != nil {
			t.Fatal(err)
		}
		s, err := Open(dir)
		if err == nil {
			_ = s.Close()
		}
		if !errors.Is(err, c.want) {
			t.Errorf("%s: %v", name, err)
		}
		if c.want == nil {
			continue
		}
		if index, _ := os.ReadFile(filepath.Join(dir, "index.log")); string(index) != c.index || blobs(t, dir) != 2 {
			t.Errorf("%s: it refused (%v) after changing the files", name, err)
		}
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir); !errors.Is(err, errCorrupt) || blobs(t, dir) != 2 {
		t.Errorf("no journal: %v, %d blobs", err, blobs(t, dir))
	}
}

// failingSync is a disk that takes every write and cannot promise to keep it.
type failingSync struct{ *os.File }

func (failingSync) Sync() error { return syscall.EIO }

func breakJournal(s *Store) { s.journal.f = failingSync{s.journal.f.(*os.File)} }

// After a failed fsync the line may be on the disk or not. The next Open finds
// the new content or the old one, and never a name without its bytes.
func TestFailedSync(t *testing.T) {
	for _, kept := range []bool{true, false} {
		for name, write := range map[string]func(s *Store, id string) error{
			"put": func(s *Store, _ string) error {
				_, err := s.Put(t.Context(), "lake", "k", "", strings.NewReader("new"), Condition{})
				return err
			},
			"part": func(s *Store, id string) error {
				_, err := s.PutPart(t.Context(), "lake", "big", id, 1, strings.NewReader("new"))
				return err
			},
		} {
			dir := t.TempDir()
			s := open(t, dir)
			put(t, s, "k", "old")
			id, err := s.CreateUpload("lake", "big", "")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.PutPart(t.Context(), "lake", "big", id, 1, strings.NewReader("old")); err != nil {
				t.Fatal(err)
			}
			size := s.journal.size
			breakJournal(s)
			if err := write(s, id); !errors.Is(err, syscall.EIO) {
				t.Fatalf("%s: %v", name, err)
			}
			if err := write(s, id); err == nil || !strings.Contains(err.Error(), "journal is read-only") {
				t.Fatalf("%s after the failure: %v", name, err)
			}
			_ = s.Close()
			want := "new"
			if !kept {
				want = "old"
				if err := os.Truncate(filepath.Join(dir, "index.log"), size); err != nil {
					t.Fatal(err)
				}
			}
			s = open(t, dir)
			parts, err := s.Parts("lake", "big", id)
			if err != nil || len(parts) != 1 {
				t.Fatalf("%s: %v, %v", name, parts, err)
			}
			got := content(t, s, "k")
			if name == "part" {
				b, err := os.ReadFile(s.blobPath(parts[0].Blob.ID))
				if err != nil {
					t.Fatal(err)
				}
				got = string(b)
			}
			if got != want || blobs(t, dir) != 2 {
				t.Errorf("%s, line kept %v: %q with %d blobs, want %q with 2", name, kept, got, blobs(t, dir), want)
			}
		}
	}
}

// written is what a disk gets of a file, as far as a Sync promises it.
type written struct {
	*os.File
	pending, synced string
}

func (w *written) WriteAt(b []byte, at int64) (int, error) {
	w.pending += fmt.Sprintf("%d:%s", at, b)
	return w.File.WriteAt(b, at)
}

func (w *written) Sync() error {
	w.synced = w.pending
	return w.File.Sync()
}

// The line that TestFailedSync finds again may be only in memory.
func TestLastLineIsWrittenAgain(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	at := s.journal.size
	put(t, s, "k", "x")
	_ = s.Close()
	path := filepath.Join(dir, "index.log")
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	j, err := openJournal(path, func(record) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	disk := &written{File: j.f.(*os.File)}
	j.f = disk
	if err := errors.Join(j.trim(), j.close()); err != nil {
		t.Fatal(err)
	}
	if want := fmt.Sprintf("%d:%s", at, before[at:]); disk.synced != want {
		t.Errorf("synced %q, want %q", disk.synced, want)
	}
	if after, _ := os.ReadFile(path); !bytes.Equal(after, before) {
		t.Errorf("the journal is now %q, before %q", after, before)
	}
}

// Two processes would sweep each other's blobs and overwrite each other's lines.
func TestOneOwner(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	put(t, s, "a", "one")
	if _, err := Open(dir); err == nil || !strings.Contains(err.Error(), dir+" is in use by another process") {
		t.Fatalf("a second store opened the same directory: %v", err)
	}
	put(t, s, "b", "two")
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open(t, dir)
	if a, b := content(t, s, "a"), content(t, s, "b"); a != "one" || b != "two" {
		t.Fatalf("a = %q, b = %q", a, b)
	}
}

func TestJournalCompaction(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	for i := range 2500 {
		put(t, s, fmt.Sprint("k", i%5), fmt.Sprint(i))
	}
	st, _ := os.Stat(filepath.Join(dir, "index.log"))
	if st.Size() > 300_000 {
		t.Fatalf("journal has %d bytes for 5 objects", st.Size())
	}
	_ = s.Close()
	s = open(t, dir)
	if got := content(t, s, "k4"); got != "2499" {
		t.Fatalf("k4 = %q", got)
	}
}

func TestUploadSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	id, err := s.CreateUpload("lake", "big", "")
	if err != nil {
		t.Fatal(err)
	}
	one, err := s.PutPart(t.Context(), "lake", "big", id, 1, strings.NewReader("hello "))
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	s = open(t, dir)
	two, err := s.PutPart(t.Context(), "lake", "big", id, 2, strings.NewReader("world"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.CompleteUpload("lake", "big", id, []part{{Number: 2, ETag: two}, {Number: 1, ETag: one}}, Condition{}); !errors.Is(err, ErrInvalidPart) {
		t.Fatalf("parts out of order accepted: %v", err)
	}
	if _, err := s.CompleteUpload("lake", "big", id, []part{{Number: 1, ETag: one}, {Number: 2, ETag: two}}, Condition{}); err != nil {
		t.Fatal(err)
	}
	_, r, err := s.Get("lake", "big")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, err := r.Seek(4, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 4)
	if _, err := io.ReadFull(r, b); err != nil || string(b) != "o wo" {
		t.Fatalf("read across parts: %q, %v", b, err)
	}
}

// The parts of an upload that nobody finishes go when the next upload starts, not
// only when the store does.
func TestAbandonedUpload(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	put(t, s, "k", "x")
	var ids []string
	for _, age := range []time.Duration{uploadTTL + time.Hour, uploadTTL - time.Hour} {
		id, err := s.CreateUpload("lake", "big", "")
		if err != nil {
			t.Fatal(err)
		}
		for n := range 3 {
			if _, err := s.PutPart(t.Context(), "lake", "big", id, n+1, strings.NewReader("part")); err != nil {
				t.Fatal(err)
			}
		}
		s.uploads[id].Started = time.Now().Add(-age).UnixMilli()
		ids = append(ids, id)
	}
	if _, err := s.CreateUpload("lake", "other", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Parts("lake", "big", ids[0]); !errors.Is(err, ErrNoSuchUpload) {
		t.Errorf("the old upload: %v", err)
	}
	if parts, err := s.Parts("lake", "big", ids[1]); err != nil || len(parts) != 3 {
		t.Errorf("the recent upload: %v, %v", parts, err)
	}
	if n := blobs(t, dir); n != 1+3 {
		t.Errorf("%d blobs, want 4", n)
	}
	records := 0
	for range s.live() {
		records++
	}
	if n := s.countLive(); n != records || n != 1+1+2+3 {
		t.Errorf("%d records are live, countLive says %d", records, n)
	}
}

// The child stores objects as fast as it can and says which ones were
// acknowledged. It is killed at an arbitrary moment.
func TestKillNine(t *testing.T) {
	if dir := os.Getenv("OBJECT_STORE_VICTIM"); dir != "" {
		victim(dir)
		return
	}
	dir := t.TempDir()
	acked := map[string]string{}
	for round := range 6 {
		cmd := exec.Command(os.Args[0], "-test.run=^TestKillNine$")
		cmd.Env = append(os.Environ(), "OBJECT_STORE_VICTIM="+dir)
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		lines := bufio.NewScanner(out)
		for n := 0; n < 40+17*round && lines.Scan(); n++ {
			key, etag, _ := strings.Cut(lines.Text(), " ")
			acked[key] = etag
		}
		_ = cmd.Process.Kill()
		for lines.Scan() { // acknowledged before the signal arrived
			if key, etag, ok := strings.Cut(lines.Text(), " "); ok && len(etag) == 32 {
				acked[key] = etag
			}
		}
		_ = cmd.Wait()

		s, err := Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		page, err := s.List("lake", "", "", "", "", 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range page.Objects {
			body := content(t, s, o.Key)
			if sum := md5.Sum([]byte(body)); hex.EncodeToString(sum[:]) != o.ETag {
				t.Fatalf("%s: content does not match its ETag", o.Key)
			}
		}
		for key := range acked {
			if _, err := s.Stat("lake", key); err != nil {
				t.Fatalf("acknowledged object %s is gone: %v", key, err)
			}
		}
		if n := blobs(t, dir); n != len(page.Objects) {
			t.Fatalf("%d blobs for %d objects", n, len(page.Objects))
		}
		_ = s.Close()
	}
	if len(acked) < 100 {
		t.Fatalf("only %d objects acknowledged, the test proves little", len(acked))
	}
}

func victim(dir string) {
	s, err := Open(dir)
	if err != nil {
		fmt.Println("error", err)
		return
	}
	_ = s.CreateBucket("lake")
	for g := range 4 {
		go func() {
			for i := 0; ; i++ {
				body := strings.Repeat(randomID(), 200*(1+i%7))
				o, err := s.Put(context.Background(), "lake", fmt.Sprintf("%d/%s", g, randomID()), "", strings.NewReader(body), Condition{})
				if err != nil {
					return
				}
				fmt.Println(o.Key, o.ETag)
			}
		}()
	}
	select {}
}
