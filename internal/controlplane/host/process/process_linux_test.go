package process

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/host"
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
