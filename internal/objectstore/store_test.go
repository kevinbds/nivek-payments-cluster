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
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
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
