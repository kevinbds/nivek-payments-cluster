package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
)

// snapshot is the content of a state file. Endpoints are not in it: they are
// computed again and sent to the host after a restart. Neither are nodes: the
// host says which ones are still there.
type snapshot struct {
	Sequence    int64                          `json:"sequence"`
	ConfigMaps  map[string]*manifest.ConfigMap `json:"configMaps"`
	Claims      map[string]*manifest.Claim     `json:"claims"`
	Services    map[string]*Service            `json:"services"`
	Deployments map[string]*Deployment         `json:"deployments"`
	Autoscalers map[string]*Autoscaler         `json:"autoscalers"`
	ReplicaSets map[string]*ReplicaSet         `json:"replicaSets"`
	Pods        map[string]*Pod                `json:"pods"`
}

// disk writes to two files in turns. Each file has a number and a checksum, so
// a write cut in the middle only loses itself: the other file still has the
// state before it. This does not depend on an atomic rename, which a browser
// file system may not have.
type disk struct {
	dir  string
	turn uint64 // number of the last good write
}

type header struct {
	Format int    `json:"format"`
	Turn   uint64 `json:"turn"`
	SHA256 string `json:"sha256"`
}

const format = 1

func (d *disk) file(turn uint64) string {
	return filepath.Join(d.dir, fmt.Sprintf("state-%d.json", turn%2))
}

func openDisk(dir string, into *snapshot) (*disk, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	d := &disk{dir: dir}
	var best []byte
	var broken error
	for slot := range uint64(2) {
		// A file keeps the mode it was created with.
		if err := os.Chmod(d.file(slot), 0o600); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
		h, body, err := readState(d.file(slot))
		switch {
		case errors.Is(err, fs.ErrNotExist):
		case err != nil:
			broken = errors.Join(broken, err)
		case best == nil || h.Turn > d.turn:
			d.turn, best = h.Turn, body
		}
	}
	if best == nil {
		// One unreadable file and no other is the first write ever, cut in the
		// middle: nothing was confirmed to anybody. Two mean a broken volume.
		if broken != nil && d.exists(0) && d.exists(1) {
			return nil, fmt.Errorf("no readable state in %s: %w", dir, broken)
		}
		return d, nil
	}
	if broken != nil {
		slog.Warn("a state file is damaged, using the other one", "err", broken)
	}
	return d, json.Unmarshal(best, into)
}

func (d *disk) exists(slot uint64) bool {
	_, err := os.Stat(d.file(slot))
	return err == nil
}

func readState(file string) (header, []byte, error) {
	raw, err := os.ReadFile(file)
	if err != nil {
		return header{}, nil, err
	}
	first, body, ok := bytes.Cut(raw, []byte("\n"))
	var h header
	if err := json.Unmarshal(first, &h); err != nil || !ok {
		return h, nil, fmt.Errorf("%s: damaged header", file)
	}
	if h.Format != format {
		return h, nil, fmt.Errorf("%s: format %d is not supported", file, h.Format)
	}
	if sum := sha256.Sum256(body); hex.EncodeToString(sum[:]) != h.SHA256 {
		return h, nil, fmt.Errorf("%s: checksum does not match", file)
	}
	return h, body, nil
}

func (d *disk) write(body []byte) error {
	sum := sha256.Sum256(body)
	first, err := json.Marshal(header{Format: format, Turn: d.turn + 1, SHA256: hex.EncodeToString(sum[:])})
	if err != nil {
		return err
	}
	// Only for this user: the manifests have the variables of the pods, and
	// those may be secrets.
	f, err := os.OpenFile(d.file(d.turn+1), os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(append(append(first, '\n'), body...))
	if err == nil {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	d.turn++
	return nil
}

// ErrNotSaved means that a change is in memory only.
var ErrNotSaved = errors.New("the change is active but could not be saved")

// Flush returns when everything committed before the call is on disk.
func (s *Store) Flush() error {
	if s.disk == nil {
		return nil
	}
	s.flushing.Lock()
	defer s.flushing.Unlock()
	s.mu.RLock()
	version := s.version
	snap := snapshot{Sequence: s.t.Sequence, ConfigMaps: maps.Clone(s.t.ConfigMaps.items), Claims: maps.Clone(s.t.Claims.items),
		Services: maps.Clone(s.t.Services.items), Deployments: maps.Clone(s.t.Deployments.items), Autoscalers: maps.Clone(s.t.Autoscalers.items),
		ReplicaSets: maps.Clone(s.t.ReplicaSets.items), Pods: maps.Clone(s.t.Pods.items)}
	s.mu.RUnlock()
	if version == s.saved {
		return nil
	}
	// Objects are immutable, so encoding does not need the lock.
	body, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	if err := s.disk.write(body); err != nil {
		return fmt.Errorf("%w: %w", ErrNotSaved, err)
	}
	s.saved = version
	return nil
}

// Run saves changes that nobody flushed, at most once per interval, until ctx
// ends. The last state is saved before it returns.
func (s *Store) Run(ctx context.Context, interval time.Duration) error {
	for {
		select {
		case <-ctx.Done():
			return s.Flush()
		case <-s.dirty:
		}
		select {
		case <-ctx.Done():
			return s.Flush()
		case <-time.After(interval):
		}
		if err := s.Flush(); err != nil {
			slog.Error("state not saved", "err", err)
		}
	}
}
