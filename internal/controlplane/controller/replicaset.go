package controller

import (
	"cmp"
	"context"
	"crypto/rand"
	"maps"
	"slices"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/journal"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/store"
)

func (c *Cluster) replicaSetLoop() *loop {
	l := newLoop("replicaset", 1)
	l.all = func(t *store.Tables) []string {
		// Pods whose replica set is gone must be found too.
		keys := map[string]bool{}
		for _, rs := range t.ReplicaSets.List() {
			keys[rs.Name] = true
		}
		for _, p := range t.Pods.List() {
			keys[p.ReplicaSet] = true
		}
		return slices.Collect(maps.Keys(keys))
	}
	l.affected = func(ch store.Change) []string {
		if rs := either[store.ReplicaSet](ch); rs != nil {
			return []string{rs.Name}
		}
		if p := either[store.Pod](ch); p != nil {
			return []string{p.ReplicaSet}
		}
		return nil
	}
	l.reconcile = func(_ context.Context, name string) (time.Duration, error) {
		return 0, c.update(func(t *store.Tables, say say) error {
			reconcileReplicaSet(t, name, time.Now(), say)
			return nil
		})
	}
	return l
}

// reconcileReplicaSet creates or removes pods until the count is right. A pod
// on its way out no longer counts, so its replacement does not wait for it.
func reconcileReplicaSet(t *store.Tables, name string, now time.Time, say say) {
	pods := slices.DeleteFunc(t.PodsOf(name), (*store.Pod).Deleting)
	rs, want := t.ReplicaSets.Get(name), 0
	if rs != nil {
		want = rs.Replicas
	}
	for range want - len(pods) {
		p := newPod(t, rs, now)
		t.Pods.Put(p.Name, p)
		say(journal.Normal, "SuccessfulCreate", "ReplicaSet/"+name, "Created pod %s", p.Name)
	}
	if extra := len(pods) - want; extra > 0 {
		slices.SortFunc(pods, leastUseful)
		for _, p := range pods[:extra] {
			deletePod(t, p.Name, now)
			say(journal.Normal, "SuccessfulDelete", "ReplicaSet/"+name, "Deleted pod %s", p.Name)
		}
	}
}

func newPod(t *store.Tables, rs *store.ReplicaSet, now time.Time) *store.Pod {
	name := ""
	for name == "" || t.Pods.Get(name) != nil {
		var b [5]byte
		_, _ = rand.Read(b[:]) // never fails
		name = rs.Name + "-" + encodeName(b[:])
	}
	labels := maps.Clone(rs.Template.Metadata.Labels)
	labels["pod-template-hash"] = rs.Hash
	t.Sequence++
	return &store.Pod{Name: name, Deployment: rs.Deployment, ReplicaSet: rs.Name, Hash: rs.Hash, Labels: labels, Template: rs.Template,
		Sequence: t.Sequence, CreatedAt: now, State: store.PodWaiting, Reason: store.ReasonPending}
}

// leastUseful orders pods by how little is lost without them: not scheduled,
// not ready, restarted more often, younger.
func leastUseful(a, b *store.Pod) int {
	yes := func(v bool) int {
		if v {
			return 1
		}
		return 0
	}
	return cmp.Or(
		cmp.Compare(yes(a.Scheduled), yes(b.Scheduled)),
		cmp.Compare(yes(a.Serving()), yes(b.Serving())),
		cmp.Compare(b.Restarts, a.Restarts),
		cmp.Compare(b.Sequence, a.Sequence))
}

// deletePod asks for the end of a pod. The pod controller carries it out and
// removes the object when the container is gone.
func deletePod(t *store.Tables, name string, now time.Time) {
	t.Pods.Modify(name, func(p *store.Pod) {
		if !p.Deleting() {
			p.DeletedAt = now
		}
	})
}
