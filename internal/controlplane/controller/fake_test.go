package controller

import (
	"bufio"
	"context"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/host"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/store"
)

// fakeHost is a test double: pods are entries in a map. The tests run in a
// synctest bubble, so the clock is fake too and nothing depends on speed.
type fakeHost struct {
	mu        sync.Mutex
	emit      func(host.Event)
	pods      map[string]host.Spec
	endpoints map[string][]string
	log       []string // creates and terminates, in order
	starts    []time.Time

	// health answers the probes, by default always 200.
	health func(spec host.Spec, path string) int
	// boot runs when a pod starts, to let it crash later.
	boot      func(spec host.Spec)
	createErr error
	pulling   bool  // Create waits for an image that never arrives
	routeErr  error // of SetEndpoints
	stopping  map[string]bool
	stopTime  time.Duration // that a pod takes to stop when it is asked to
	joined    []host.Event  // repeated to whoever watches
}

func newFakeHost() *fakeHost {
	return &fakeHost{pods: map[string]host.Spec{}, endpoints: map[string][]string{}, stopping: map[string]bool{}}
}

func (h *fakeHost) Watch(emit func(host.Event)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.emit = emit
	for _, e := range h.joined {
		emit(e)
	}
}

// tell reports what a device said to whoever watches now.
func (h *fakeHost) tell(e host.Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.emit(e)
}

func (h *fakeHost) Create(ctx context.Context, spec host.Spec) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.pulling {
		h.mu.Unlock()
		<-ctx.Done()
		h.mu.Lock()
		return ctx.Err()
	}
	if h.createErr != nil {
		return h.createErr
	}
	if _, ok := h.pods[spec.Name]; ok {
		return fmt.Errorf("pod %s already exists", spec.Name)
	}
	h.pods[spec.Name] = spec
	h.log = append(h.log, "create "+spec.Name)
	h.starts = append(h.starts, time.Now())
	if h.boot != nil {
		go h.boot(spec)
	}
	return nil
}

// exit ends a pod, whoever decided it.
func (h *fakeHost) exit(name string, code int, reason string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.pods[name]; ok {
		delete(h.pods, name)
		delete(h.stopping, name)
		h.emit(host.Event{Pod: name, Type: host.Exited, At: time.Now().UnixMilli(), Code: code, Reason: reason})
	}
}

func (h *fakeHost) Terminate(name string, grace time.Duration) {
	h.mu.Lock()
	_, running := h.pods[name]
	asked := h.stopping[name]
	if running && !asked {
		h.stopping[name] = true
		for service, pods := range h.endpoints {
			if slices.Contains(pods, name) {
				h.log = append(h.log, "terminate "+name+" while in "+service)
			}
		}
		h.log = append(h.log, "terminate "+name)
	}
	h.mu.Unlock()
	switch {
	case !running || asked && grace > 0:
	case h.stopTime == 0 || grace == 0:
		h.exit(name, 137, host.Killed)
	case h.stopTime <= grace:
		time.AfterFunc(h.stopTime, func() { h.exit(name, 0, host.Completed) })
	default:
		time.AfterFunc(grace, func() { h.exit(name, 137, host.Killed) })
	}
}

func (h *fakeHost) Running(context.Context) ([]string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Sorted(maps.Keys(h.pods)), nil
}

func (h *fakeHost) SetEndpoints(service string, _ []manifest.ServicePort, pods []string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.routeErr == nil {
		h.endpoints[service] = pods
	}
	return h.routeErr
}

func (h *fakeHost) Dial(_ context.Context, name string, _ int) (net.Conn, error) {
	h.mu.Lock()
	spec, ok := h.pods[strings.TrimSuffix(name, ".pod")]
	health := h.health
	h.mu.Unlock()
	if !ok {
		return nil, syscall.ECONNREFUSED
	}
	client, server := net.Pipe()
	go func() {
		defer func() { _ = server.Close() }()
		req, err := http.ReadRequest(bufio.NewReader(server))
		if err != nil {
			return
		}
		status := http.StatusOK
		if health != nil {
			status = health(spec, req.URL.Path)
		}
		_, _ = fmt.Fprintf(server, "HTTP/1.1 %d x\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", status)
	}()
	return client, nil
}

// change edits the behavior while the cluster runs.
func (h *fakeHost) change(f func(h *fakeHost)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	f(h)
}

func (h *fakeHost) startTimes() []time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.starts)
}

func (h *fakeHost) history() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.log)
}

func (h *fakeHost) serving(service string) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.endpoints[service]
}

// cluster runs the controllers inside a bubble.
type cluster struct {
	*Cluster
	t    *testing.T
	fake *fakeHost
	stop func()
}

func start(t *testing.T, s *store.Store, h *fakeHost, cfg Config) *cluster {
	t.Helper()
	c := &cluster{Cluster: New(s, h, cfg), t: t, fake: h}
	slog.SetDefault(slog.New(slog.DiscardHandler))
	c.Pending = func(context.Context, string, string) (int64, error) { return 0, fmt.Errorf("no queue in this test") }
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, func() {}) }()
	c.stop = sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	// A goroutine that outlives this makes the bubble fail.
	t.Cleanup(c.stop)
	return c
}

func memoryStore(t *testing.T) *store.Store {
	t.Helper()
	s, err := store.Open("")
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func newCluster(t *testing.T, cfg Config) *cluster {
	t.Helper()
	return start(t, memoryStore(t), newFakeHost(), cfg)
}

func (c *cluster) apply(yaml string) {
	c.t.Helper()
	objects, err := manifest.Parse([]byte(yaml))
	if err != nil {
		c.t.Fatal(err)
	}
	if _, err := c.Apply(objects, false); err != nil {
		c.t.Fatal(err)
	}
	synctest.Wait()
}

// after lets the fake time pass and waits for the controllers to be idle.
func (c *cluster) after(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

func (c *cluster) deployment(name string) *store.Deployment {
	c.t.Helper()
	var d *store.Deployment
	c.Store.View(func(t *store.Tables) { d = t.Deployments.Get(name) })
	if d == nil {
		c.t.Fatalf("no deployment %s", name)
	}
	return d
}

func (c *cluster) pods() []*store.Pod {
	var out []*store.Pod
	c.Store.View(func(t *store.Tables) { out = t.Pods.List() })
	return out
}

func (c *cluster) onlyPod() *store.Pod {
	c.t.Helper()
	pods := c.pods()
	if len(pods) != 1 {
		c.t.Fatalf("want one pod, got %d", len(pods))
	}
	return pods[0]
}

func (c *cluster) reasons(object string) []string {
	var out []string
	events, _ := c.Events.After(0)
	for _, e := range events {
		if strings.HasPrefix(e.Object, object) {
			out = append(out, e.Reason)
		}
	}
	return out
}

func (c *cluster) count(reason string) int {
	n := 0
	events, _ := c.Events.After(0)
	for _, e := range events {
		if e.Reason == reason {
			n++
		}
	}
	return n
}

// options builds a Deployment and its Service.
type options struct {
	name, version, strategy, extra, annotations, probes, volume, memory string
	replicas                                                            int
}

func (o options) yaml() string {
	def := func(v *string, d string) {
		if *v == "" {
			*v = d
		}
	}
	def(&o.name, "web")
	def(&o.version, "v1")
	def(&o.strategy, "{type: RollingUpdate, rollingUpdate: {maxSurge: 1, maxUnavailable: 0}}")
	def(&o.probes, "readinessProbe: {httpGet: {path: /readyz, port: 8080}, periodSeconds: 1}")
	def(&o.memory, "64Mi")
	def(&o.annotations, "{}")
	volume := ""
	if o.volume != "" {
		volume = fmt.Sprintf("          volumeMounts: [{name: data, mountPath: /data}]\n      volumes: [{name: data, persistentVolumeClaim: {claimName: %s}}]\n", o.volume)
	}
	return fmt.Sprintf(`
apiVersion: v1
kind: Service
metadata: {name: %[1]s}
spec: {selector: {app: %[1]s}, ports: [{port: 8080}]}
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: %[1]s, annotations: %[6]s}
spec:
  replicas: %[2]d
  selector: {matchLabels: {app: %[1]s}}
  strategy: %[4]s
%[5]s
  template:
    metadata: {labels: {app: %[1]s}}
    spec:
      containers:
        - name: main
          image: payments-cluster:dev
          args: [test]
          env: [{name: VERSION, value: "%[3]s"}]
          resources: {limits: {memory: %[8]s}}
          %[7]s
%[9]s`, o.name, o.replicas, o.version, o.strategy, o.extra, o.annotations, o.probes, o.memory, volume)
}
