// Package controller moves the cluster towards the desired state. Each
// controller is a loop of its own over a queue of names. A loop always starts
// from the stored state, never from the event that woke it, so a lost, late or
// repeated event only costs time.
package controller

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/host"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/journal"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/store"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/workqueue"
)

// Config has what an operator may tune. The zero value takes the defaults.
type Config struct {
	// MemoryBudget is the most the limits of all scheduled pods may add up to.
	MemoryBudget int64
	// Resync is how often every object is looked at without an event.
	Resync time.Duration
	// RestartBackoff doubles after each exit up to RestartBackoffMax. A
	// container that ran for twice the maximum starts from the beginning.
	RestartBackoff, RestartBackoffMax time.Duration
	// AutoscalerPeriod is the time between two readings of a metric.
	AutoscalerPeriod time.Duration
	// NodeMonitorGracePeriod is how long a joined device may be silent before
	// its node is NotReady. UnreachableToleration is how long a pod stays on it
	// after that when its manifest does not say.
	NodeMonitorGracePeriod, UnreachableToleration time.Duration
}

func (c *Config) defaults() {
	def := func(v *time.Duration, d time.Duration) {
		if *v == 0 {
			*v = d
		}
	}
	if c.MemoryBudget == 0 {
		c.MemoryBudget = 2560 << 20
	}
	def(&c.Resync, 30*time.Second)
	def(&c.RestartBackoff, 10*time.Second)
	def(&c.RestartBackoffMax, 5*time.Minute)
	def(&c.AutoscalerPeriod, 5*time.Second)
	// The defaults of Kubernetes since 1.32.
	def(&c.NodeMonitorGracePeriod, 50*time.Second)
	def(&c.UnreachableToleration, 5*time.Minute)
}

// Cluster is the state, the host and the controllers between them.
type Cluster struct {
	Store  *store.Store
	Host   host.Host
	Events *journal.Events
	Output *journal.Pods
	Config Config

	// Pending reads how many messages a consumer still has to finish.
	Pending func(ctx context.Context, stream, consumer string) (int64, error)

	loops      []*loop
	nodes      *loop
	heartbeats heartbeats
	observer   *observer
	probes     *http.Client
	probers    probers
	scaling    scalingHistory
	creating   sync.Map // name of a pod to the context.CancelFunc of its Host.Create
}

// New wires the controllers. Nothing runs before Run.
func New(s *store.Store, h host.Host, cfg Config) *Cluster {
	cfg.defaults()
	c := &Cluster{Store: s, Host: h, Events: journal.NewEvents(1000), Output: journal.NewPods(256 << 10), Config: cfg,
		observer: newObserver(), probers: probers{active: map[string]*prober{}}, scaling: scalingHistory{}, heartbeats: heartbeats{last: map[string]time.Time{}}}
	// Each request gets its own connection: a probe must notice a pod that no
	// longer accepts them.
	client := func() *http.Client {
		return &http.Client{
			Transport: &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, _, addr string) (net.Conn, error) {
				name, port, err := net.SplitHostPort(addr)
				if err != nil {
					return nil, err
				}
				n, err := strconv.Atoi(port)
				if err != nil {
					return nil, err
				}
				return h.Dial(ctx, name, n)
			}},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	c.probes = client()
	c.Pending = brokerPending(client())
	c.nodes = c.nodeLoop()
	c.loops = []*loop{
		c.deploymentLoop(), c.replicaSetLoop(), c.schedulerLoop(), c.podLoop(), c.probeLoop(), c.endpointsLoop(), c.autoscalerLoop(), c.nodes,
	}
	s.Subscribe(func(changes []store.Change) {
		for _, l := range c.loops {
			for _, change := range changes {
				for _, key := range l.affected(change) {
					l.queue.Add(key)
				}
			}
		}
	})
	s.Subscribe(c.stopCreating)
	c.addLocalNode()
	return c
}

// Run takes over the pods that are already running and then keeps the cluster
// in shape until ctx ends. Pods stay running when it returns.
func (c *Cluster) Run(ctx context.Context, adopted func()) error {
	c.Host.Watch(c.observer.add)
	if err := c.synchronize(ctx, true); err != nil {
		return fmt.Errorf("finding the running pods: %w", err)
	}
	adopted()
	var wg sync.WaitGroup
	defer wg.Wait()
	wg.Go(func() { c.observe(ctx) })
	for _, l := range c.loops {
		wg.Go(func() { l.run(ctx, c.Store, c.Config.Resync) })
	}
	<-ctx.Done()
	return nil
}

// loop is one controller.
type loop struct {
	name    string
	workers int
	queue   *workqueue.Queue
	// affected maps a change to the keys that must be looked at.
	affected func(store.Change) []string
	// all lists every key, for the start and for the periodic resync.
	all func(*store.Tables) []string
	// reconcile returns when to look again even if nothing changes. Zero means
	// that only an event matters.
	reconcile func(ctx context.Context, key string) (time.Duration, error)
	// stop releases what the reconciles started.
	stop func()
}

func newLoop(name string, workers int) *loop {
	return &loop{name: name, workers: workers, queue: workqueue.New(50*time.Millisecond, 30*time.Second)}
}

func (l *loop) run(ctx context.Context, s *store.Store, resync time.Duration) {
	var wg sync.WaitGroup
	for range l.workers {
		wg.Go(func() { l.work(ctx) })
	}
	tick := time.NewTicker(resync)
	defer tick.Stop()
	for running := true; running; {
		var keys []string
		s.View(func(t *store.Tables) { keys = l.all(t) })
		for _, k := range keys {
			l.queue.Add(k)
		}
		select {
		case <-ctx.Done():
			running = false
		case <-tick.C:
		}
	}
	wg.Wait()
	l.queue.Close()
	if l.stop != nil {
		l.stop()
	}
}

func (l *loop) work(ctx context.Context) {
	for {
		key, ok := l.queue.Next(ctx)
		if !ok {
			return
		}
		again, err := l.reconcile(ctx, key)
		l.queue.Done(key)
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			slog.Error("reconcile failed, will retry", "controller", l.name, "key", key, "err", err)
			l.queue.Retry(key)
		default:
			l.queue.Forget(key)
			if again > 0 {
				l.queue.AddAfter(key, again)
			}
		}
	}
}

// say records an event about an object, Kind/name.
type say func(severity, reason, object, format string, args ...any)

// update runs a transaction and publishes its events with it: another
// controller cannot react, and speak, before they are there.
func (c *Cluster) update(f func(t *store.Tables, say say) error) error {
	type event struct{ severity, reason, object, message string }
	var events []event
	err := c.Store.Update(func(t *store.Tables) error {
		err := f(t, func(severity, reason, object, format string, args ...any) {
			events = append(events, event{severity, reason, object, fmt.Sprintf(format, args...)})
		})
		if err != nil {
			return err
		}
		for _, e := range events {
			c.Events.Add(e.severity, e.reason, e.object, e.message)
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, e := range events {
		level := slog.LevelInfo
		if e.severity == journal.Warning {
			level = slog.LevelWarn
		}
		slog.Log(context.Background(), level, e.message, "reason", e.reason, "object", e.object)
	}
	return nil
}

// either returns the object of a change, new or deleted, when it is a T.
func either[T any](c store.Change) *T {
	if v, ok := c.New.(*T); ok {
		return v
	}
	v, _ := c.Old.(*T)
	return v
}

func names[T any](list []*T, name func(*T) string) []string {
	out := make([]string, len(list))
	for i, v := range list {
		out[i] = name(v)
	}
	return out
}

func podName(p *store.Pod) string               { return p.Name }
func deploymentName(d *store.Deployment) string { return d.Metadata.Name }
func serviceName(s *store.Service) string       { return s.Metadata.Name }
func nodeName(n *store.Node) string             { return n.Name }
func autoscalerName(a *store.Autoscaler) string { return a.Metadata.Name }

func earliest(a, b time.Duration) time.Duration {
	if a == 0 || (b > 0 && b < a) {
		return b
	}
	return a
}
