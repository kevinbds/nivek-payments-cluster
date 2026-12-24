package process

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/host"
)

const (
	logInterval    = 100 * time.Millisecond
	memoryInterval = time.Second
	settle         = 200 * time.Millisecond
	// keepLog is how much output an adopted pod shows from before.
	keepLog = 256 << 10
)

// pod is one process.
type pod struct {
	record
	pid    int
	dir    string
	asker  *time.Timer // sends SIGTERM
	killer *time.Timer // sends SIGKILL when the grace period ends
	oom    bool

	exited chan struct{} // closed when status is known
	status syscall.WaitStatus
	known  bool

	// adopted is set for a process started by another control plane. It is not
	// a child, so its end is only seen in the process table.
	adopted *identity
}

func (p *pod) kill() { _ = syscall.Kill(-p.pid, syscall.SIGKILL) }

// follow reports the output, the memory and the end of a pod.
func (h *Host) follow(p *pod) {
	name := p.Spec.Name
	logs := []*tail{newTail(p.dir, "stdout"), newTail(p.dir, "stderr")}
	forward := func(last bool) {
		for _, t := range logs {
			t.read(last, func(line string) {
				h.emit(host.Event{Pod: name, Type: host.Log, At: time.Now().UnixMilli(), Stream: t.stream, Line: line})
			})
		}
	}
	tick := time.NewTicker(logInterval)
	defer tick.Stop()
	var measured time.Time
	var last int64
	for running := true; running; {
		select {
		case <-p.exited:
			running = false
		case <-tick.C:
			if p.adopted != nil && !p.adopted.alive() {
				running = false
			}
		}
		forward(!running)
		if !running || time.Since(measured) < memoryInterval {
			continue
		}
		measured = time.Now()
		used := residentMemory(p.pid)
		if used != last {
			last = used
			h.emit(host.Event{Pod: name, Type: host.Usage, At: time.Now().UnixMilli(), MemoryBytes: used})
		}
		if used > p.Spec.MemoryMiB<<20 {
			h.mu.Lock()
			p.oom = true
			h.mu.Unlock()
			p.kill()
		}
	}
	for _, t := range logs {
		t.close()
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if p.killer != nil {
		p.asker.Stop()
		p.killer.Stop()
	}
	p.kill() // children it may have left behind
	e := host.Event{Pod: name, Type: host.Exited, At: time.Now().UnixMilli(), Code: -1, Reason: host.Error}
	switch {
	case p.oom:
		e.Code, e.Reason = 137, host.OOMKilled
	case !p.known:
		h.emit(host.Event{Pod: name, Type: host.Log, At: e.At, Stream: "stderr", Line: "exit code unknown: the process was started by an earlier control plane"})
	case p.status.Signaled():
		e.Code = 128 + int(p.status.Signal())
		if p.status.Signal() == syscall.SIGKILL {
			e.Reason = host.Killed
		}
	case p.status.ExitStatus() == 0:
		e.Code, e.Reason = 0, host.Completed
	default:
		e.Code = p.status.ExitStatus()
	}
	_ = os.RemoveAll(p.dir)
	delete(h.pods, name)
	h.emit(e)
}

// tail reads the lines that a pod appends to a file.
type tail struct {
	stream string
	file   *os.File
	offset int64
	punch  int64 // bytes already given back to the disk
	rest   []byte
	skip   bool // drop the first line, it is cut
}

func newTail(dir, stream string) *tail {
	t := &tail{stream: stream}
	f, err := os.OpenFile(filepath.Join(dir, stream), os.O_RDWR, 0)
	if err != nil {
		return t
	}
	t.file = f
	if info, err := f.Stat(); err == nil && info.Size() > keepLog {
		t.offset, t.skip = info.Size()-keepLog, true
	}
	return t
}

// read delivers complete lines, and also an unfinished one when it is the last
// call.
func (t *tail) read(last bool, line func(string)) {
	if t.file == nil {
		return
	}
	buf := make([]byte, 64<<10)
	for {
		n, err := t.file.ReadAt(buf, t.offset)
		t.offset += int64(n)
		t.rest = append(t.rest, buf[:n]...)
		for {
			head, tail, ok := bytes.Cut(t.rest, []byte("\n"))
			if !ok {
				break
			}
			if !t.skip {
				line(string(head))
			}
			t.rest, t.skip = tail, false
		}
		if n == 0 || err != nil {
			break
		}
	}
	if last && len(t.rest) > 0 {
		line(string(t.rest))
	}
	// Give read blocks back, so a pod that logs for days does not fill the
	// disk. The file keeps its size and the pod does not notice.
	if done := t.offset - keepLog; done-t.punch > 1<<20 {
		const punchHole, keepSize = 0x02, 0x01
		if syscall.Fallocate(int(t.file.Fd()), punchHole|keepSize, t.punch, done-t.punch) == nil {
			t.punch = done
		}
	}
}

func (t *tail) close() {
	if t.file != nil {
		_ = t.file.Close()
	}
}

// identity tells a process from a later one with the same number.
type identity struct {
	pid   int
	start string // in clock ticks since boot
}

func (i identity) alive() bool {
	start, ok := startTime(i.pid)
	return ok && start == i.start
}

// startTime fails for a process that does not exist or that only waits for its
// parent to collect it.
func startTime(pid int) (string, bool) {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return "", false
	}
	// The name in parentheses may have spaces. The state is field 3 and the
	// start time is field 22.
	fields := strings.Fields(string(b[bytes.LastIndexByte(b, ')')+1:]))
	if len(fields) < 20 || fields[0] == "Z" || fields[0] == "X" {
		return "", false
	}
	return fields[19], true
}

// processes finds the pods of a host in the process table.
func processes(dir string) (map[string]identity, error) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil, err
	}
	found := map[string]identity{}
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		start, ok := startTime(pid)
		if !ok {
			continue
		}
		b, err := os.ReadFile(fmt.Sprintf("/proc/%d/environ", pid))
		if err != nil {
			continue // another user, or gone
		}
		env := map[string]string{}
		for v := range bytes.SplitSeq(b, []byte{0}) {
			if k, value, ok := strings.Cut(string(v), "="); ok {
				env[k] = value
			}
		}
		// A child of a pod inherits the variables. Only the pod leads a group.
		if group, err := syscall.Getpgid(pid); env[envDir] == dir && env["POD_NAME"] != "" && err == nil && group == pid {
			found[env["POD_NAME"]] = identity{pid, start}
		}
	}
	return found, nil
}

// residentMemory is what the process alone holds, without its code.
func residentMemory(pid int) int64 {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return 0
	}
	_, rest, _ := strings.Cut(string(b), "RssAnon:")
	line, _, _ := strings.Cut(rest, "kB")
	n, _ := strconv.ParseInt(strings.TrimSpace(line), 10, 64)
	return n << 10
}
