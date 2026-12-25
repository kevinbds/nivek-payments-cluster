// Package process runs each pod as a child process, for tests and for
// development on Linux. A pod gets its own loopback address (127.x.y.z), so
// every pod can listen on the same port, and a service is a small TCP proxy on
// an address of its own.
//
// What it does not give: a mount namespace (paths under a volume are rewritten
// in arguments and variables instead) and a hard memory limit (the resident
// memory is measured every second and the pod is killed above the limit).
package process

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"maps"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/host"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
)

// envDir marks the processes of one host. The process table is the only record
// of what runs: unlike a file with process ids it cannot be out of date.
const envDir = "CLUSTER_HOST_DIR"

// Host starts pods under one directory.
type Host struct {
	dir    string // absolute, with pods/ and volumes/
	images string // directory with one executable per image
	subnet byte   // 127.<subnet>.0.0/16
	lock   *os.File

	emit func(host.Event)
	wg   sync.WaitGroup

	mu       sync.Mutex
	pods     map[string]*pod
	services map[string]*proxy
	nextIP   int
}

// record is pods/<name>/pod.json, what a later control plane needs to adopt
// the pod.
type record struct {
	Spec host.Spec `json:"spec"`
	IP   string    `json:"ip"`
}

// New uses dir for logs and volumes, and looks for the executables of the
// images in another directory.
func New(dir, images string) (*Host, error) {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	// A pod starts in its own directory, where a relative path means another file.
	if images, err = filepath.Abs(images); err != nil {
		return nil, err
	}
	for _, d := range []string{"pods", "volumes"} {
		if err := os.MkdirAll(filepath.Join(dir, d), 0o700); err != nil {
			return nil, err
		}
	}
	// The files have the variables of the pods, and those may be secrets. The
	// directory may be there from before, with another mode.
	if err := os.Chmod(dir, 0o700); err != nil {
		return nil, err
	}
	lock, err := lockDir(dir)
	if err != nil {
		return nil, err
	}
	// Two clusters on one machine should not meet on the same addresses.
	sum := fnv.New32a()
	_, _ = sum.Write([]byte(dir))
	h := &Host{dir: dir, images: images, lock: lock, subnet: byte(16 + sum.Sum32()%224), pods: map[string]*pod{}, services: map[string]*proxy{}}
	addresses := map[string]string{}
	if b, err := os.ReadFile(h.addressFile()); err == nil {
		// Pods that are still running have these in their environment.
		if err := json.Unmarshal(b, &addresses); err != nil {
			_ = lock.Close()
			return nil, fmt.Errorf("%s: %w", h.addressFile(), err)
		}
	}
	for name, ip := range addresses {
		h.services[name] = newProxy(ip)
	}
	return h, nil
}

// lockDir keeps a second control plane away: it would adopt the pods of the
// first one and end them when it stops. The kernel drops the lock with the
// process, however it ends, and pods do not inherit the file.
func lockDir(dir string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("another control plane uses %s: %w", dir, err)
	}
	return f, nil
}

func (h *Host) addressFile() string           { return filepath.Join(h.dir, "services.json") }
func (h *Host) podDir(name string) string     { return filepath.Join(h.dir, "pods", name) }
func (h *Host) volumeDir(claim string) string { return filepath.Join(h.dir, "volumes", claim) }

// Watch implements host.Host.
func (h *Host) Watch(emit func(host.Event)) { h.emit = emit }

// Create implements host.Host.
func (h *Host) Create(_ context.Context, spec host.Spec) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.pods[spec.Name] != nil {
		return fmt.Errorf("pod %s already exists", spec.Name)
	}
	// Checked again, because the saved state is not validated when it is read.
	if !manifest.ValidImage(spec.Image) {
		return fmt.Errorf("%q is not the name of an image", spec.Image)
	}
	program := filepath.Join(h.images, spec.Image)
	if _, err := os.Stat(program); err != nil {
		return fmt.Errorf("image %q has no executable: %w", spec.Image, err)
	}
	dir := h.podDir(spec.Name)
	if err := errors.Join(os.RemoveAll(dir), os.MkdirAll(dir, 0o755)); err != nil {
		return err
	}
	if spec.Volume != nil {
		if err := os.MkdirAll(h.volumeDir(spec.Volume.Name), 0o755); err != nil {
			return err
		}
	}
	r := record{Spec: spec, IP: h.freeIP()}
	env, err := h.environment(r)
	if err != nil {
		return err
	}
	if err := writeJSON(filepath.Join(dir, "pod.json"), r); err != nil {
		return err
	}
	cmd := exec.Command(program, h.inVolume(spec, spec.Args)...)
	cmd.Env, cmd.Dir = env, dir
	// Its own group, so an interrupt in the terminal reaches only the control
	// plane, which then stops the pods in order.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	// Files and not pipes: a pod must survive the control plane that started it.
	stdout, err := os.OpenFile(filepath.Join(dir, "stdout"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer func() { _ = stdout.Close() }()
	stderr, err := os.OpenFile(filepath.Join(dir, "stderr"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer func() { _ = stderr.Close() }()
	cmd.Stdout, cmd.Stderr = stdout, stderr
	if err := cmd.Start(); err != nil {
		return err
	}
	p := &pod{record: r, pid: cmd.Process.Pid, dir: dir, exited: make(chan struct{})}
	h.pods[spec.Name] = p
	h.wg.Go(func() {
		_ = cmd.Wait()
		p.status, p.known = cmd.ProcessState.Sys().(syscall.WaitStatus)
		close(p.exited)
	})
	h.wg.Go(func() { h.follow(p) })
	return nil
}

// environment does not inherit anything but the path, like a container.
func (h *Host) environment(r record) ([]string, error) {
	env := map[string]string{
		"PATH": os.Getenv("PATH"), "HOME": h.podDir(r.Spec.Name), envDir: h.dir, "LISTEN_HOST": r.IP,
		// The browser kernel sets the same: the runtime cannot see the limit.
		"GOMEMLIMIT": strconv.FormatInt(r.Spec.MemoryMiB*8/10, 10) + "MiB",
	}
	names := slices.Sorted(maps.Keys(r.Spec.Env))
	for _, k := range names {
		env[k] = h.inVolume(r.Spec, []string{r.Spec.Env[k]})[0]
	}
	added := false
	for _, s := range r.Spec.Services {
		if h.services[s] == nil {
			h.services[s] = newProxy(h.serviceIP())
			added = true
		}
		env["SERVICE_ADDR_"+strings.ToUpper(strings.ReplaceAll(s, "-", "_"))] = h.services[s].ip
	}
	if added {
		if err := h.saveAddresses(); err != nil {
			return nil, err
		}
	}
	list := make([]string, 0, len(env))
	for k, v := range env {
		list = append(list, k+"="+v)
	}
	return list, nil
}

// inVolume points paths under the mount to the real directory of the volume.
func (h *Host) inVolume(spec host.Spec, values []string) []string {
	out := slices.Clone(values)
	if spec.Volume == nil {
		return out
	}
	for i, v := range out {
		if rest, ok := strings.CutPrefix(v, spec.Volume.Path); ok && (rest == "" || rest[0] == '/') {
			out[i] = h.volumeDir(spec.Volume.Name) + rest
		}
	}
	return out
}

// Pods use 127.x.0.1 to 127.x.127.254 and services what is above.
func (h *Host) freeIP() string {
	for {
		h.nextIP = h.nextIP%(127*254) + 1
		ip := fmt.Sprintf("127.%d.%d.%d", h.subnet, (h.nextIP-1)/254, (h.nextIP-1)%254+1)
		used := false
		for _, p := range h.pods {
			used = used || p.IP == ip
		}
		if !used {
			return ip
		}
	}
}

func (h *Host) serviceIP() string {
	n := len(h.services)
	return fmt.Sprintf("127.%d.%d.%d", h.subnet, 128+n/254, n%254+1)
}

func (h *Host) saveAddresses() error {
	addresses := map[string]string{}
	for name, s := range h.services {
		addresses[name] = s.ip
	}
	return writeJSON(h.addressFile(), addresses)
}

func writeJSON(file string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if err := os.WriteFile(file+".tmp", b, 0o644); err != nil {
		return err
	}
	return os.Rename(file+".tmp", file)
}

// Terminate implements host.Host: SIGTERM, and SIGKILL after the grace period.
//
// A connection that a service gave to the pod just before it let go may still
// wait to be accepted, and a server that stops would reset it. Nothing tells
// when the last one was accepted, so the pod gets a moment.
func (h *Host) Terminate(name string, grace time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	p := h.pods[name]
	switch {
	case p == nil:
	case grace <= 0:
		p.kill()
	case p.killer == nil:
		later := func(d time.Duration, signal func()) *time.Timer {
			return time.AfterFunc(d, func() {
				h.mu.Lock()
				defer h.mu.Unlock()
				if h.pods[name] == p {
					signal()
				}
			})
		}
		p.asker = later(settle, func() { _ = syscall.Kill(p.pid, syscall.SIGTERM) })
		p.killer = later(settle+grace, p.kill)
	}
}

// Running implements host.Host and adopts processes of an earlier control
// plane.
func (h *Host) Running(context.Context) ([]string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	found, err := processes(h.dir)
	if err != nil {
		return nil, err
	}
	for name, id := range found {
		if h.pods[name] != nil {
			continue
		}
		var r record
		b, err := os.ReadFile(filepath.Join(h.podDir(name), "pod.json"))
		if err == nil {
			err = json.Unmarshal(b, &r)
		}
		if err != nil {
			slog.Error("process without a record, stopping it", "pod", name, "pid", id.pid, "err", err)
			_ = syscall.Kill(id.pid, syscall.SIGKILL)
			continue
		}
		p := &pod{record: r, pid: id.pid, dir: h.podDir(name), exited: make(chan struct{}), adopted: &id}
		h.pods[name] = p
		h.wg.Go(func() { h.follow(p) })
	}
	h.removeLeftovers()
	return slices.Sorted(maps.Keys(h.pods)), nil
}

// removeLeftovers deletes the files of pods that ended while no control plane
// was looking.
func (h *Host) removeLeftovers() {
	entries, err := os.ReadDir(filepath.Join(h.dir, "pods"))
	if err != nil {
		return
	}
	for _, e := range entries {
		if h.pods[e.Name()] == nil {
			_ = os.RemoveAll(h.podDir(e.Name()))
		}
	}
}

// SetEndpoints implements host.Host.
func (h *Host) SetEndpoints(service string, ports []manifest.ServicePort, pods []string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.services[service]
	if s == nil {
		if ports == nil {
			return nil
		}
		s = newProxy(h.serviceIP())
		h.services[service] = s
		if err := h.saveAddresses(); err != nil {
			return err
		}
	}
	numbers := []int{}
	for _, p := range ports {
		numbers = append(numbers, p.Port)
	}
	ips := []string{}
	for _, name := range pods {
		if p := h.pods[name]; p != nil {
			ips = append(ips, p.IP)
		}
	}
	return s.set(numbers, ips)
}

// Dial implements host.Host.
func (h *Host) Dial(ctx context.Context, name string, port int) (net.Conn, error) {
	h.mu.Lock()
	var pod *pod
	service := h.services[name]
	target, single := strings.CutSuffix(name, ".pod")
	if single {
		pod = h.pods[target]
	}
	h.mu.Unlock()
	switch {
	case pod != nil:
		var d net.Dialer
		return d.DialContext(ctx, "tcp", net.JoinHostPort(pod.IP, strconv.Itoa(port)))
	case single || service == nil:
		return nil, fmt.Errorf("dial %s:%d: %w", name, port, syscall.EHOSTUNREACH)
	}
	return service.dial(ctx, port)
}

// Close stops every pod and waits for them. A control plane that is killed
// does not get here, and its pods go on until the next one adopts them.
func (h *Host) Close() {
	h.mu.Lock()
	pods := slices.Collect(maps.Keys(h.pods))
	for _, s := range h.services {
		s.close()
	}
	h.mu.Unlock()
	for _, name := range pods {
		h.Terminate(name, 5*time.Second)
	}
	h.wg.Wait()
	_ = h.lock.Close()
}
