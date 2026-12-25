package store

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"
)

func addPod(t *testing.T, s *Store, name string) {
	t.Helper()
	if err := s.Update(func(t *Tables) error { t.Sequence++; t.Pods.Put(name, &Pod{Name: name}); return nil }); err != nil {
		t.Fatal(err)
	}
}

func podNames(s *Store) (out []string) {
	s.View(func(t *Tables) {
		for _, p := range t.Pods.List() {
			out = append(out, p.Name)
		}
	})
	return out
}

func mustOpen(t *testing.T, dir string) *Store {
	t.Helper()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestFailedTransactionLeavesNothing(t *testing.T) {
	s := mustOpen(t, "")
	addPod(t, s, "a")
	notified := 0
	s.Subscribe(func([]Change) { notified++ })
	boom := errors.New("boom")
	err := s.Update(func(t *Tables) error {
		t.Sequence = 9
		t.Pods.Modify("a", func(p *Pod) { p.Restarts = 7 })
		t.Pods.Put("b", &Pod{Name: "b"})
		t.Pods.Delete("a")
		return boom
	})
	if !errors.Is(err, boom) || notified != 0 {
		t.Fatalf("err %v, %d notifications", err, notified)
	}
	s.View(func(tables *Tables) {
		if a := tables.Pods.Get("a"); a == nil || a.Restarts != 0 || tables.Pods.Len() != 1 || tables.Sequence != 1 {
			t.Errorf("a %+v, %d pods, sequence %d", a, tables.Pods.Len(), tables.Sequence)
		}
	})
}

func TestEqualObjectIsNotAChange(t *testing.T) {
	s := mustOpen(t, "")
	addPod(t, s, "a")
	var changes []Change
	s.Subscribe(func(c []Change) { changes = append(changes, c...) })
	_ = s.Update(func(t *Tables) error { t.Pods.Modify("a", func(p *Pod) { p.Name = "a" }); return nil })
	if len(changes) != 0 {
		t.Fatalf("%d changes", len(changes))
	}
	_ = s.Update(func(t *Tables) error { t.Pods.Modify("a", func(p *Pod) { p.Ready = true }); return nil })
	if len(changes) != 1 || changes[0].Old.(*Pod).Ready || !changes[0].New.(*Pod).Ready {
		t.Errorf("the old object must stay as it was: %+v", changes)
	}
}

func TestStateSurvivesARestart(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	for _, name := range []string{"a", "b", "c"} {
		addPod(t, s, name)
		if err := s.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	addPod(t, s, "not flushed")
	again := mustOpen(t, dir)
	if got := podNames(again); len(got) != 3 {
		t.Errorf("pods %v", got)
	}
	again.View(func(tables *Tables) {
		if tables.Sequence != 3 {
			t.Errorf("sequence %d", tables.Sequence)
		}
	})
}

// A crash in the middle of a write leaves any prefix of the new file. Every
// one of them must bring back the state of the write before.
func TestTornWrite(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	addPod(t, s, "a")
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	addPod(t, s, "b")
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	last := s.disk.file(s.disk.turn)
	whole, err := os.ReadFile(last)
	if err != nil {
		t.Fatal(err)
	}
	for size := range len(whole) {
		if err := os.WriteFile(last, whole[:size], 0o644); err != nil {
			t.Fatal(err)
		}
		again, err := Open(dir)
		if err != nil {
			t.Fatalf("cut at %d of %d bytes: %v", size, len(whole), err)
		}
		if got := podNames(again); len(got) != 1 || got[0] != "a" {
			t.Fatalf("cut at %d of %d bytes: %v", size, len(whole), got)
		}
	}
	// The next write goes over the damaged file and not over the good one.
	again := mustOpen(t, dir)
	addPod(t, again, "c")
	if err := again.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := podNames(mustOpen(t, dir)); len(got) != 2 {
		t.Errorf("pods %v", got)
	}
}

func TestDamagedVolumeIsAnError(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"state-0.json", "state-1.json"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("{}\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := Open(dir); err == nil {
		t.Error("an unreadable state must not look like an empty cluster")
	}
}

func TestStateIsPrivate(t *testing.T) {
	dir := t.TempDir()
	mode := func(file string) os.FileMode {
		t.Helper()
		info, err := os.Stat(filepath.Join(dir, file))
		if err != nil {
			t.Fatal(err)
		}
		return info.Mode().Perm()
	}
	s := mustOpen(t, dir)
	for _, name := range []string{"a", "b"} {
		addPod(t, s, name)
		if err := s.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	files := []string{"state-0.json", "state-1.json"}
	for _, f := range files {
		if m := mode(f); m != 0o600 {
			t.Errorf("new %s: %o", f, m)
		}
		if err := os.Chmod(filepath.Join(dir, f), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	mustOpen(t, dir)
	for _, f := range files {
		if m := mode(f); m != 0o600 {
			t.Errorf("%s from before: %o", f, m)
		}
	}
}

func TestWriteErrorIsReported(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "volume")
	s := mustOpen(t, dir)
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	addPod(t, s, "a")
	if err := s.Flush(); !errors.Is(err, ErrNotSaved) {
		t.Fatalf("got %v", err)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := s.Flush(); err != nil {
		t.Fatalf("a later flush must try again: %v", err)
	}
	if got := podNames(mustOpen(t, dir)); len(got) != 1 {
		t.Errorf("pods %v", got)
	}
}

func TestRunSavesInTheBackgroundAndAtTheEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		s := mustOpen(t, dir)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error)
		go func() { done <- s.Run(ctx, time.Second) }()
		addPod(t, s, "a")
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if got := podNames(mustOpen(t, dir)); len(got) != 1 {
			t.Errorf("in the background: %v", got)
		}
		addPod(t, s, "b")
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if got := podNames(mustOpen(t, dir)); len(got) != 2 {
			t.Errorf("at the end: %v", got)
		}
	})
}
