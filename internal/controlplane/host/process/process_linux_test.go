package process

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/host"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/journal"
)

func newHost(t *testing.T, dir, images string) (*Host, <-chan host.Event) {
	t.Helper()
	h, err := New(dir, images)
	if err != nil {
		t.Fatal(err)
	}
	events := make(chan host.Event, 1000)
	h.Watch(func(e host.Event) { events <- e })
	t.Cleanup(h.Close)
	return h, events
}

// program is a directory of images with one of them, a program of the system.
func program(t *testing.T, image, name string) string {
	t.Helper()
	path, err := exec.LookPath(name)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.Symlink(path, filepath.Join(dir, image)); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestImageIsNeverAPath(t *testing.T) {
	dir := t.TempDir()
	if err := os.Rename(program(t, "sleep", "sleep"), filepath.Join(dir, "elsewhere")); err != nil {
		t.Fatal(err)
	}
	h, _ := newHost(t, filepath.Join(dir, "host"), filepath.Join(dir, "images"))
	for _, image := range []string{"../elsewhere/sleep", "..", ".", "/", ""} {
		err := h.Create(t.Context(), host.Spec{Name: "web-1", Image: image, Args: []string{"60"}, MemoryMiB: 64})
		if err == nil || !strings.Contains(err.Error(), "is not the name of an image") {
			t.Errorf("%q: %v", image, err)
		}
	}
	if pods, err := h.Running(t.Context()); err != nil || len(pods) != 0 {
		t.Errorf("running %v, %v", pods, err)
	}
}

func TestRelativeImagesDirectory(t *testing.T) {
	images := program(t, "sleep", "sleep")
	t.Chdir(filepath.Dir(images))
	h, _ := newHost(t, t.TempDir(), filepath.Base(images))
	if err := h.Create(t.Context(), host.Spec{Name: "web-1", Image: "sleep", Args: []string{"60"}, MemoryMiB: 64}); err != nil {
		t.Error(err)
	}
}

func TestOneHostForADirectory(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	h, err := New(dir, dir)
	if err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(dir); err != nil || info.Mode().Perm() != 0o700 {
		t.Errorf("other users can look into the pods: %v, %v", info.Mode(), err)
	}
	if _, err := New(dir, dir); err == nil || !strings.Contains(err.Error(), "another control plane uses "+dir) {
		t.Errorf("a second one: %v", err)
	}
	h.Close()
	again, err := New(dir, dir)
	if err != nil {
		t.Fatalf("after the first one ended: %v", err)
	}
	again.Close()
}

// output is the file of a pod and the tail that follows it.
func output(t *testing.T) (*tail, func(string)) {
	t.Helper()
	dir := t.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, "stdout"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	logs := newTail(dir, "stdout")
	t.Cleanup(func() { logs.close(); _ = f.Close() })
	return logs, func(text string) {
		if _, err := f.WriteString(text); err != nil {
			t.Fatal(err)
		}
	}
}

// The follower also measures the memory of the pod, so it must come back from
// a pod that writes faster than it reads.
func TestReadingEndsWhileThePodWrites(t *testing.T) {
	logs, write := output(t)
	block := strings.Repeat("x", len(logs.buf)-1) + "\n"
	write(block)
	for _, last := range []bool{false, true} {
		read := 0
		logs.read(last, func(string) {
			if read++; read > 20 {
				t.Fatal("still reading what was written meanwhile")
			}
			write(block + block)
		})
	}

	var flood strings.Builder
	for i := range 2 * maxRead / 16 {
		fmt.Fprintf(&flood, "line %010d\n", i)
	}
	write(flood.String())
	var lines []string
	logs.read(false, func(line string) { lines = append(lines, line) })
	if len(lines) > keepLog/16 || lines[len(lines)-1] != fmt.Sprintf("line %010d", 2*maxRead/16-1) {
		t.Errorf("%d lines, the last one is %q", len(lines), lines[len(lines)-1])
	}
	if i := slices.IndexFunc(lines, func(l string) bool { return len(l) != 15 }); i >= 0 {
		t.Errorf("a line that is cut: %q", lines[i])
	}
	if logs.punch < maxRead {
		t.Errorf("only %d bytes were given back to the disk", logs.punch)
	}
}

func TestLineWithoutEnd(t *testing.T) {
	logs, write := output(t)
	var lines []string
	add := func(line string) { lines = append(lines, line) }
	for range 5 {
		write(strings.Repeat("x", 2<<20))
		logs.read(false, add)
		if cap(logs.rest) > 1<<20 {
			t.Fatalf("%d bytes in memory", cap(logs.rest))
		}
	}
	write("\nshort\nunfinished")
	logs.read(false, add)
	if len(lines) != 2 || len(lines[0]) <= journal.MaxLine || lines[1] != "short" {
		t.Fatalf("%d lines", len(lines))
	}
	logs.read(true, add)
	if len(lines) != 3 || lines[2] != "unfinished" {
		t.Errorf("%d lines, the last one is %q", len(lines), lines[len(lines)-1])
	}
}

// A connection that is still looking for its pod when the service closes is in
// no list yet, and close waits for it.
func TestCloseEndsLateConnections(t *testing.T) {
	pod, err := net.Listen("tcp", "127.0.0.1:0") // accepts and never closes
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pod.Close() }()
	s := newProxy("127.0.0.2")
	s.close()
	s.pods = []string{"127.0.0.1"} // what the connection had read before
	client, peer := net.Pipe()
	defer func() { _ = peer.Close() }()
	ended := make(chan struct{})
	go func() { s.forward(client, pod.Addr().(*net.TCPAddr).Port); close(ended) }()
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Error("the connection was left open")
	}
}
