package controller

import (
	"context"
	"maps"
	"sync"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/host"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/journal"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/store"
)

// heartbeat is how often a device says that it is there (docs/contracts.md).
const heartbeat = time.Second

// unreachable keeps new pods away from a node that does not answer, and sends
// the ones it has somewhere else.
var unreachable = []manifest.Taint{
	{Key: manifest.TaintUnreachable, Effect: manifest.NoSchedule},
	{Key: manifest.TaintUnreachable, Effect: manifest.NoExecute},
}

// heartbeats has the last time each joined device was heard. It is not in the
// store: once a second nothing else changes.
type heartbeats struct {
	mu   sync.Mutex
	last map[string]time.Time
}

func (h *heartbeats) set(node string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.last[node] = time.Now()
}

func (h *heartbeats) forget(node string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.last, node)
}

func (h *heartbeats) get(node string) time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.last[node]
}

// HeardFrom is when a node last said that it is there. It is zero for this
// device, which does not have to.
func (c *Cluster) HeardFrom(node string) time.Time { return c.heartbeats.get(node) }

// silent is true while it is not clear whether a device is still there. What a
// probe finds out then says something about the way to the pod, and nothing
// about the pod. Probes of a real node run on it and do not have this problem.
func (c *Cluster) silent(node string) bool {
	return node != "" && time.Since(c.heartbeats.get(node)) > 2*heartbeat
}

func (c *Cluster) nodeLoop() *loop {
	l := newLoop("node", 1)
	l.all = func(t *store.Tables) []string { return names(t.Nodes.List(), nodeName) }
	l.affected = func(ch store.Change) []string {
		if n := either[store.Node](ch); n != nil {
			return []string{n.Name}
		}
		return nil
	}
	l.reconcile = c.reconcileNode
	return l
}

// addLocalNode registers this device, with the whole budget.
func (c *Cluster) addLocalNode() {
	_ = c.Store.Update(func(t *store.Tables) error {
		now := time.Now()
		t.Nodes.Put(store.LocalNode, &store.Node{Name: store.LocalNode, Labels: map[string]string{manifest.LabelHostname: store.LocalNode},
			Memory: c.Config.MemoryBudget, JoinedAt: now, Ready: true, ReadyAt: now})
		return nil
	})
}

// nodeJoined registers a device. The host repeats the event when it is asked
// again, and that proves nothing about a device that went silent.
func (c *Cluster) nodeJoined(e host.Event) error {
	return c.update(func(t *store.Tables, say say) error {
		if old := t.Nodes.Get(e.Node); old != nil {
			if old.JoinedAt.Equal(e.Time()) {
				return nil
			}
			t.Nodes.Delete(e.Node) // it left and came back, and the first event was lost
			collectPods(t, time.Now(), say)
		}
		c.heartbeats.set(e.Node)
		labels := maps.Clone(e.Labels)
		if labels == nil {
			labels = map[string]string{}
		}
		labels[manifest.LabelHostname] = e.Node
		t.Nodes.Put(e.Node, &store.Node{Name: e.Node, Labels: labels, Taints: []manifest.Taint{{Key: manifest.TaintGuest, Effect: manifest.NoSchedule}},
			Memory: e.MemoryMiB << 20, JoinedAt: e.Time(), Ready: true, ReadyAt: e.Time()})
		say(journal.Normal, "RegisteredNode", "Node/"+e.Node, "Joined with %s", manifest.FormatMemory(e.MemoryMiB<<20))
		return nil
	})
}

// nodeAlive only wakes the controller of a node that was given up.
func (c *Cluster) nodeAlive(name string) {
	c.heartbeats.set(name)
	back := false
	c.Store.View(func(t *store.Tables) { n := t.Nodes.Get(name); back = n != nil && !n.Ready })
	if back {
		c.nodes.queue.Add(name)
	}
}

// nodeLeft needs no grace period: the device is known to be gone.
func (c *Cluster) nodeLeft(name, reason string) error {
	c.heartbeats.forget(name)
	return c.update(func(t *store.Tables, say say) error {
		if t.Nodes.Get(name) == nil {
			return nil
		}
		t.Nodes.Delete(name)
		say(journal.Warning, "RemovingNode", "Node/"+name, "Left the cluster: %s", reason)
		collectPods(t, time.Now(), say)
		return nil
	})
}

// collectPods deletes the pods whose node is no longer in the cluster, like the
// pod garbage collector of Kubernetes. Their replica sets put others in their
// place at once. Those are new pods, so no back-off holds them.
func collectPods(t *store.Tables, now time.Time, say say) {
	for _, p := range t.Pods.List() {
		if p.Node == "" || p.Deleting() || t.Nodes.Get(p.Node) != nil {
			continue
		}
		deletePod(t, p.Name, now)
		say(journal.Warning, "DeletionByPodGC", "Pod/"+p.Name, "Node %s is no longer in the cluster", p.Node)
	}
}

// reconcileNode gives up a node that stopped answering and takes it back when
// it answers again. In between its pods are evicted, each when its toleration
// ends.
func (c *Cluster) reconcileNode(_ context.Context, name string) (again time.Duration, err error) {
	if name == store.LocalNode {
		return 0, nil
	}
	err = c.update(func(t *store.Tables, say say) error {
		n := t.Nodes.Get(name)
		if n == nil {
			return nil
		}
		now := time.Now()
		left := c.Config.NodeMonitorGracePeriod - now.Sub(c.heartbeats.get(name))
		switch {
		case left > 0 && !n.Ready:
			setReady(t, n, true, now)
			say(journal.Normal, "NodeReady", "Node/"+name, "Answers again")
		case left <= 0 && n.Ready:
			setReady(t, n, false, now)
			say(journal.Warning, "NodeNotReady", "Node/"+name, "Stopped answering, nothing heard for %s", c.Config.NodeMonitorGracePeriod)
		}
		if left > 0 {
			again = left
			return nil
		}
		again = c.evict(t, t.Nodes.Get(name), now, say)
		return nil
	})
	return again, err
}

func setReady(t *store.Tables, n *store.Node, ready bool, now time.Time) {
	t.Nodes.Modify(n.Name, func(n *store.Node) {
		n.Ready, n.ReadyAt = ready, now
		n.Taints = []manifest.Taint{{Key: manifest.TaintGuest, Effect: manifest.NoSchedule}}
		if !ready {
			n.Taints = append(n.Taints, unreachable...)
		}
	})
	for _, p := range t.Pods.List() {
		if p.Node == n.Name {
			t.Pods.Modify(p.Name, func(p *store.Pod) { p.Unreachable = !ready })
		}
	}
}

// evict deletes the pods that no longer tolerate a silent node, and returns
// when to look again.
func (c *Cluster) evict(t *store.Tables, n *store.Node, now time.Time, say say) (again time.Duration) {
	for _, p := range t.Pods.List() {
		if p.Node != n.Name || p.Deleting() {
			continue
		}
		stays, always := p.Template.Spec.ToleratesFor(unreachable[1], c.Config.UnreachableToleration)
		if always {
			continue
		}
		if wait := n.ReadyAt.Add(stays).Sub(now); wait > 0 {
			again = earliest(again, wait)
			continue
		}
		deletePod(t, p.Name, now)
		say(journal.Warning, "TaintManagerEviction", "Pod/"+p.Name, "Node %s has not answered for %s", n.Name, now.Sub(c.heartbeats.get(n.Name)).Round(time.Second))
	}
	return again
}
