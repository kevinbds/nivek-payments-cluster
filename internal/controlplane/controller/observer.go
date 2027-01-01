package controller

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/host"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/journal"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/store"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
)

// observer keeps the events of the host in order until somebody handles them.
// It has no limit because add runs in a callback that must not block.
type observer struct {
	mu     sync.Mutex
	events []host.Event
	wake   chan struct{}
}

func newObserver() *observer { return &observer{wake: make(chan struct{}, 1)} }

func (o *observer) add(e host.Event) {
	o.mu.Lock()
	o.events = append(o.events, e)
	o.mu.Unlock()
	select {
	case o.wake <- struct{}{}:
	default:
	}
}

func (o *observer) take() []host.Event {
	o.mu.Lock()
	defer o.mu.Unlock()
	events := o.events
	o.events = nil
	return events
}

// observe records what the host says, and compares notes with it from time to
// time in case an event was lost.
func (c *Cluster) observe(ctx context.Context) {
	tick := time.NewTicker(c.Config.Resync)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.observer.wake:
			c.handleEvents()
		case <-tick.C:
			if err := c.synchronize(ctx, false); err != nil && ctx.Err() == nil {
				slog.Warn("pods not compared with the host", "err", err)
			}
		}
	}
}

func (c *Cluster) handleEvents() {
	for _, e := range c.observer.take() {
		if e.Type == host.Log || e.Type == host.Usage {
			known := false
			c.Store.View(func(t *store.Tables) { known = t.Pods.Get(e.Pod) != nil })
			if !known {
				continue // nobody would forget its output later
			}
		}
		var err error
		switch e.Type {
		case host.Log:
			c.Output.Append(e.Pod, e.Time(), e.Stream, e.Line)
		case host.Usage:
			c.Output.SetMemory(e.Pod, e.MemoryBytes)
		case host.Started:
			err = c.markRunning(e.Pod, e.Time())
		case host.Exited:
			err = c.ended(e.Pod, store.Exit{Code: e.Code, Reason: e.Reason, At: e.Time()})
		case host.NodeJoined:
			err = c.nodeJoined(e)
		case host.NodeAlive:
			c.nodeAlive(e.Node)
		case host.NodeLeft:
			err = c.nodeLeft(e.Node, e.Reason)
		}
		if err != nil {
			slog.Error("event of the host not recorded", "pod", e.Pod, "node", e.Node, "type", e.Type, "err", err)
		}
	}
}

// synchronize compares the pods of the store with the ones that really run.
// The first time it adopts what a previous control plane left behind.
func (c *Cluster) synchronize(ctx context.Context, first bool) error {
	before := map[string]int{} // container each pod had before the question
	c.Store.View(func(t *store.Tables) {
		for _, p := range t.Pods.List() {
			if p.State != store.PodWaiting && (first || p.State == store.PodRunning) {
				before[p.Name] = p.Starts
			}
		}
	})
	running, err := c.Host.Running(ctx)
	if err != nil {
		return err
	}
	if first {
		// A pod may still be starting for a control plane that is gone. Nobody
		// waits for it, so it starts again.
		again := false
		for name := range before {
			if !slices.Contains(running, name) {
				c.Host.Terminate(name, 0)
				again = true
			}
		}
		if again {
			if running, err = c.Host.Running(ctx); err != nil {
				return err
			}
		}
	}
	// Whatever ended before the answer has its event in the queue.
	c.handleEvents()

	adopted := 0
	var orphans []string
	err = c.update(func(t *store.Tables, say say) error {
		now := time.Now()
		collectPods(t, now, say) // of devices that left while nobody was looking
		for name, starts := range before {
			p := t.Pods.Get(name)
			if p == nil || p.State == store.PodWaiting || p.Starts != starts {
				continue
			}
			switch {
			case slices.Contains(running, name):
				adopted++
				if p.State == store.PodCreating {
					t.Pods.Modify(name, func(p *store.Pod) { p.State, p.Reason, p.StartedAt = store.PodRunning, "", now })
				}
			case p.Deleting():
				t.Pods.Delete(name)
			default:
				// The host went away with the pod: this is not a crash loop.
				t.Pods.Modify(name, func(p *store.Pod) {
					p.State, p.Reason, p.Message = store.PodWaiting, store.ReasonHostRestarted, "The host was no longer running this pod"
					p.Ready, p.Started, p.Unhealthy = false, false, ""
					p.LastExit = &store.Exit{Code: -1, Reason: store.ReasonHostRestarted, StartedAt: p.StartedAt, At: now}
					p.Restarts++
					p.RetryAt = time.Time{}
				})
				say(journal.Warning, "Lost", "Pod/"+name, "The host was no longer running this pod")
			}
		}
		for _, name := range running {
			if t.Pods.Get(name) == nil {
				orphans = append(orphans, name)
			}
		}
		for _, name := range orphans {
			say(journal.Warning, "Orphan", "Pod/"+name, "Running without being in the state of the cluster, stopping it")
		}
		if first && adopted > 0 {
			say(journal.Normal, "Adopted", "ControlPlane/"+platform.PodName(), "Took over %d running pods", adopted)
		}
		if first {
			// Time without a control plane does not count against a rollout.
			for _, d := range t.Deployments.List() {
				if !d.Status.Rollout.Complete {
					t.Deployments.Modify(d.Metadata.Name, func(d *store.Deployment) { d.Status.Rollout.ProgressAt = now })
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, name := range orphans {
		c.Host.Terminate(name, 0)
	}
	return nil
}
