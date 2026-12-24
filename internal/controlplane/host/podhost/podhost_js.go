//go:build js && wasm

// Package podhost runs pods as workers of the browser kernel, through
// globalThis.podhost (docs/contracts.md).
package podhost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"slices"
	"sync"
	"syscall/js"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/host"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
)

// Host talks to the kernel.
type Host struct {
	js      js.Value
	onEvent js.Func
	emit    func(host.Event)

	listing  sync.Mutex // one list at a time
	mu       sync.Mutex
	found    map[string]bool       // pods that started, renewed by each list
	created  map[string]bool       // pods that exist and did not start yet
	stopping map[string]bool       // pods that were asked to stop
	pending  map[string]chan error // pods inside Create, told if they die there
}

// New fails when this pod is not the control plane.
func New() (*Host, error) {
	v := js.Global().Get("podhost")
	if v.IsUndefined() {
		return nil, errors.New("globalThis.podhost is missing: only the control-plane pod gets it")
	}
	return &Host{js: v, found: map[string]bool{}, created: map[string]bool{}, stopping: map[string]bool{}, pending: map[string]chan error{}}, nil
}

// Watch implements host.Host. The callback stays registered for the life of
// the process.
func (h *Host) Watch(emit func(host.Event)) {
	h.emit = emit
	h.onEvent = js.FuncOf(func(_ js.Value, a []js.Value) any {
		var e host.Event
		if err := json.Unmarshal([]byte(a[0].String()), &e); err != nil {
			slog.Error("event of the kernel not understood", "err", err)
			return nil
		}
		h.handle(e)
		return nil
	})
	h.js.Call("watch", h.onEvent)
}

func (h *Host) handle(e host.Event) {
	h.mu.Lock()
	switch e.Type {
	case host.Started:
		h.found[e.Pod] = true
		delete(h.created, e.Pod)
	case host.Exited:
		delete(h.stopping, e.Pod)
		delete(h.found, e.Pod)
		delete(h.created, e.Pod)
		if died := h.pending[e.Pod]; died != nil {
			// Create reports this one, or the exit would be taken for the exit
			// of the next container of the pod.
			delete(h.pending, e.Pod)
			h.mu.Unlock()
			died <- fmt.Errorf("the pod ended while it was starting: %s", e.Reason)
			return
		}
	}
	h.mu.Unlock()
	h.emit(e)
}

// Create implements host.Host.
func (h *Host) Create(ctx context.Context, spec host.Spec) error {
	died := make(chan error, 1)
	h.mu.Lock()
	h.pending[spec.Name] = died
	delete(h.stopping, spec.Name) // of a container that had ended already
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.pending[spec.Name] == died {
			delete(h.pending, spec.Name)
		}
	}()
	answer, err := h.create(spec, func() {
		h.mu.Lock()
		h.created[spec.Name] = true
		h.mu.Unlock()
	})
	if err != nil {
		return err
	}
	select {
	case err := <-answer:
		return err
	case err := <-died:
		return err
	case <-ctx.Done():
	}
	h.js.Call("kill", spec.Name)
	select {
	case <-answer:
	case <-died:
	}
	return ctx.Err()
}

// create calls the kernel. accepted runs in the order of the events.
func (h *Host) create(spec any, accepted func()) (<-chan error, error) {
	b, err := json.Marshal(spec)
	if err != nil {
		return nil, err
	}
	answer := make(chan error, 1)
	var ok, fail js.Func
	settle := func(err error) {
		ok.Release()
		fail.Release()
		answer <- err
	}
	ok = js.FuncOf(func(js.Value, []js.Value) any { accepted(); settle(nil); return nil })
	fail = js.FuncOf(func(_ js.Value, a []js.Value) any {
		settle(errors.New(js.Global().Get("String").Invoke(a[0]).String()))
		return nil
	})
	h.js.Call("create", string(b)).Call("then", ok, fail)
	return answer, nil
}

// Terminate implements host.Host. The kernel asks once: a controller that
// looks at the pod again must not give it more time.
func (h *Host) Terminate(name string, grace time.Duration) {
	if grace <= 0 {
		h.js.Call("kill", name)
		return
	}
	h.mu.Lock()
	asked := h.stopping[name]
	h.stopping[name] = true
	h.mu.Unlock()
	if !asked {
		h.js.Call("stop", name, grace.Milliseconds())
	}
}

// Running implements host.Host. The kernel answers watch with a started event
// for each running pod, but does not say which one is the last. A create that
// it must refuse marks the end, because the kernel answers in order.
func (h *Host) Running(ctx context.Context) ([]string, error) {
	h.listing.Lock()
	defer h.listing.Unlock()
	h.mu.Lock()
	clear(h.found)
	h.mu.Unlock()
	h.js.Call("watch", h.onEvent)
	end, err := h.create(struct{}{}, func() {})
	if err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case err := <-end:
		if err == nil {
			return nil, errors.New("the kernel accepted a pod without a name")
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	all := maps.Clone(h.found)
	maps.Copy(all, h.created)
	return slices.Sorted(maps.Keys(all)), nil
}

// SetEndpoints implements host.Host. The kernel routes names only, so the
// ports do not matter.
func (h *Host) SetEndpoints(service string, _ []manifest.ServicePort, pods []string) error {
	if pods == nil {
		pods = []string{}
	}
	b, err := json.Marshal(pods)
	if err != nil {
		return err
	}
	h.js.Call("endpoints", service, string(b))
	return nil
}

// Dial implements host.Host.
func (h *Host) Dial(ctx context.Context, name string, port int) (net.Conn, error) {
	return platform.Dial(ctx, name, port)
}
