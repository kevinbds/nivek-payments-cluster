//go:build js && wasm

package podhost

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"syscall/js"
	"testing"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/host"
)

// kernel answers like runtime/src/kernel.ts: in order, never inside the call,
// and with a started event for each running pod when somebody watches.
const kernel = `
globalThis.podhost = (() => {
  const pods = new Map(); // name to { started, spec, reject }
  let watcher = null;
  const later = (f) => setTimeout(f, 0);
  const emit = (e) => later(() => watcher?.(JSON.stringify({ at: 1000, ...e })));
  const end = (name, code, reason) => {
    const p = pods.get(name);
    if (!p) return;
    pods.delete(name);
    p.dead = true;
    emit({ pod: name, type: 'exited', code, reason });
  };
  return {
    pods, calls: [], images: new Map(), nodes: [],
    create(text) {
      const spec = JSON.parse(text);
      return new Promise((resolve, reject) => later(async () => {
        if (typeof spec.name !== 'string') return later(() => reject(new Error('invalid pod name undefined')));
        if (pods.has(spec.name)) return later(() => reject(new Error('pod ' + spec.name + ' already exists')));
        const pod = { spec, started: false, dead: false };
        pods.set(spec.name, pod);
        await this.images.get(spec.image);
        if (pod.dead) return later(() => reject(new Error('was killed before it started')));
        later(resolve);
        if (spec.image === 'silent') return;
        later(() => { if (!pod.dead) { pod.started = true; emit({ pod: spec.name, type: 'started' }); } });
      }));
    },
    stop(name, graceMs) {
      this.calls.push('stop ' + name + ' ' + graceMs);
      const p = pods.get(name);
      if (p?.spec.image === 'stubborn') setTimeout(() => end(name, 137, 'Killed'), graceMs);
      else later(() => end(name, 0, 'Completed'));
    },
    kill(name) { this.calls.push('kill ' + name); later(() => end(name, 137, 'Killed')); },
    endpoints(service, list) { this.calls.push('endpoints ' + service + ' ' + list); },
    watch(cb) {
      watcher = cb;
      for (const node of this.nodes) emit(node);
      later(() => { for (const [name, p] of pods) if (p.started) emit({ pod: name, type: 'started' }); });
    },
    crash(name) { later(() => end(name, 1, 'Error')); },
  };
})()`

type events struct {
	mu   sync.Mutex
	list []host.Event
}

func (e *events) add(v host.Event) { e.mu.Lock(); e.list = append(e.list, v); e.mu.Unlock() }

func (e *events) of(t host.EventType) (pods []string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, v := range e.list {
		if v.Type == t {
			pods = append(pods, v.Pod+" "+v.Reason)
		}
	}
	return pods
}

func setup(t *testing.T) (*Host, *events, js.Value) {
	t.Helper()
	k := js.Global().Call("eval", kernel)
	h, err := New()
	if err != nil {
		t.Fatal(err)
	}
	e := &events{}
	h.Watch(e.add)
	return h, e, k
}

func spec(name, image string) host.Spec {
	return host.Spec{Name: name, Image: image, MemoryMiB: 64}
}

func running(t *testing.T, h *Host) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pods, err := h.Running(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return pods
}

func TestCreateAndList(t *testing.T) {
	h, e, k := setup(t)
	for _, name := range []string{"a", "b"} {
		if err := h.Create(t.Context(), spec(name, "x")); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.Create(t.Context(), spec("a", "x")); err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Errorf("got %v", err)
	}
	// Exists, but its program did not begin yet.
	if err := h.Create(t.Context(), spec("c", "silent")); err != nil {
		t.Fatal(err)
	}
	if got := running(t, h); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Errorf("running %v", got)
	}
	k.Call("crash", "b")
	h.Terminate("c", 0)
	if got := running(t, h); !slices.Equal(got, []string{"a"}) {
		t.Errorf("running %v", got)
	}
	if got := e.of(host.Exited); !slices.Equal(got, []string{"b Error", "c Killed"}) {
		t.Errorf("exits must come before the list that shows them: %v", got)
	}
}

func TestAnotherControlPlaneFindsThePods(t *testing.T) {
	h, _, _ := setup(t)
	if err := h.Create(t.Context(), spec("a", "x")); err != nil {
		t.Fatal(err)
	}
	running(t, h) // now it has started
	later, err := New()
	if err != nil {
		t.Fatal(err)
	}
	later.Watch(func(host.Event) {})
	if got := running(t, later); !slices.Equal(got, []string{"a"}) {
		t.Errorf("running %v", got)
	}
}

// A pod that ends while it is being created is an error of Create and not an
// event, which would be taken for the end of its next container.
func TestPodDiesWhileItIsCreated(t *testing.T) {
	h, e, k := setup(t)
	image := js.Global().Get("Promise").Call("withResolvers")
	k.Get("images").Call("set", "slow", image.Get("promise"))
	done := make(chan error, 1)
	go func() { done <- h.Create(t.Context(), spec("a", "slow")) }()
	for k.Get("pods").Get("size").Int() == 0 {
		time.Sleep(time.Millisecond)
	}
	k.Call("kill", "a")
	if err := <-done; err == nil || !strings.Contains(err.Error(), "Killed") {
		t.Errorf("got %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	go func() { done <- h.Create(ctx, spec("a", "slow")) }()
	for k.Get("pods").Get("size").Int() == 0 {
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Errorf("got %v", err)
	}
	image.Call("resolve")
	if got := running(t, h); len(got) != 0 {
		t.Errorf("running %v", got)
	}
	if got := e.of(host.Exited); len(got) != 0 {
		t.Errorf("events %v", got)
	}
	if err := h.Create(t.Context(), spec("a", "x")); err != nil {
		t.Errorf("the name must be free: %v", err)
	}
}

func TestStop(t *testing.T) {
	h, e, k := setup(t)
	for range 2 {
		for _, s := range []host.Spec{spec("a", "x"), spec("b", "stubborn")} {
			if err := h.Create(t.Context(), s); err != nil {
				t.Fatal(err)
			}
			for range 3 { // the controller may look at a pod many times
				h.Terminate(s.Name, 20*time.Millisecond)
			}
		}
		for len(running(t, h)) > 0 {
			time.Sleep(time.Millisecond)
		}
		// The pod is gone: this must not be taken for a request to the next one.
		h.Terminate("a", time.Minute)
	}
	if got := e.of(host.Exited); !slices.Equal(got, []string{"a Completed", "b Killed", "a Completed", "b Killed"}) {
		t.Errorf("exits %v", got)
	}
	if got := k.Get("calls").Call("join", "|").String(); got != "stop a 20|stop b 20|stop a 60000|stop a 20|stop b 20|stop a 60000" {
		t.Errorf("calls %s", got)
	}
}

func TestNodes(t *testing.T) {
	h, e, k := setup(t)
	k.Get("nodes").Call("push", js.Global().Get("JSON").Call("parse", `{"node": "phone", "type": "joined", "memoryMiB": 128, "labels": {"kind": "phone"}}`))
	s := spec("a", "x")
	s.Node, s.Egress = "phone", []string{}
	if err := h.Create(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	running(t, h)
	e.mu.Lock()
	defer e.mu.Unlock()
	if first := e.list[0]; first.Type != host.Started || first.Pod != "a" {
		t.Errorf("first event %+v", first)
	}
	if !slices.ContainsFunc(e.list, func(v host.Event) bool {
		return v.Type == host.NodeJoined && v.Node == "phone" && v.MemoryMiB == 128 && v.Labels["kind"] == "phone" && v.At == 1000
	}) {
		t.Errorf("events %+v", e.list)
	}
	// An empty list is not the same as none: it allows nothing.
	got := js.Global().Get("JSON").Call("stringify", k.Get("pods").Call("get", "a").Get("spec")).String()
	if !strings.Contains(got, `"node":"phone"`) || !strings.Contains(got, `"egress":[]`) {
		t.Errorf("spec %s", got)
	}
}

func TestEndpoints(t *testing.T) {
	h, _, k := setup(t)
	if err := errors.Join(h.SetEndpoints("web", nil, []string{"a", "b"}), h.SetEndpoints("web", nil, nil)); err != nil {
		t.Fatal(err)
	}
	if got := k.Get("calls").Call("join", "|").String(); got != `endpoints web ["a","b"]|endpoints web []` {
		t.Errorf("calls %s", got)
	}
}
