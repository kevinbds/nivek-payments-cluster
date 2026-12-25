package controller

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"slices"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/journal"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/store"
)

func (c *Cluster) deploymentLoop() *loop {
	l := newLoop("deployment", 1)
	l.all = func(t *store.Tables) []string { return names(t.Deployments.List(), deploymentName) }
	l.affected = func(ch store.Change) []string {
		if d := either[store.Deployment](ch); d != nil {
			return []string{d.Metadata.Name}
		}
		if rs := either[store.ReplicaSet](ch); rs != nil {
			return []string{rs.Deployment}
		}
		if p := either[store.Pod](ch); p != nil {
			return []string{p.Deployment}
		}
		return nil
	}
	l.reconcile = func(_ context.Context, name string) (time.Duration, error) {
		var again time.Duration
		err := c.update(func(t *store.Tables, say say) error {
			again = reconcileDeployment(t, name, time.Now(), say)
			return nil
		})
		return again, err
	}
	return l
}

// rollout is one look at a Deployment: its revisions and the pods they have.
type rollout struct {
	t       *store.Tables
	d       *store.Deployment
	now     time.Time
	say     say
	object  string
	sets    []*store.ReplicaSet // by revision
	current *store.ReplicaSet
	pods    map[string]podCount // by replica set
	again   time.Duration
}

type podCount struct{ live, ready, available, terminating int }

func reconcileDeployment(t *store.Tables, name string, now time.Time, say say) time.Duration {
	r := &rollout{t: t, d: t.Deployments.Get(name), now: now, say: say, object: "Deployment/" + name}
	if r.d == nil {
		for _, rs := range t.ReplicaSets.List() {
			if rs.Deployment == name {
				t.ReplicaSets.Delete(rs.Name)
			}
		}
		return 0
	}
	r.stopIdle()
	r.findCurrent()
	r.count()
	if r.d.Spec.Strategy.Type == manifest.Recreate {
		r.recreate()
	} else {
		r.roll()
	}
	r.follow()
	r.report()
	return r.again
}

func (r *rollout) modify(f func(*store.Deployment)) {
	r.t.Deployments.Modify(r.d.Metadata.Name, f)
	r.d = r.t.Deployments.Get(r.d.Metadata.Name)
}

// stopIdle takes a scale-to-zero Deployment down when nobody asked for it
// lately.
func (r *rollout) stopIdle() {
	idle := r.d.IdleTimeout()
	if idle == 0 || r.d.Replicas() == 0 {
		return
	}
	if left := r.d.WantedAt.Add(idle).Sub(r.now); left > 0 {
		r.again = earliest(r.again, left)
		return
	}
	r.say(journal.Normal, "Idle", r.object, "Nobody asked for it in %s, stopping", idle)
	r.modify(func(d *store.Deployment) { setReplicas(d, 0) })
}

func setReplicas(d *store.Deployment, n int) {
	if d.Replicas() != n {
		d.Spec.Replicas = &n
		d.Generation++
	}
}

// templateHash identifies a revision. The alphabet has no vowels and no
// look-alikes, like the one Kubernetes uses for generated names.
func templateHash(t *manifest.PodTemplate) string {
	b, err := json.Marshal(t)
	if err != nil {
		panic(err) // plain structs always encode
	}
	sum := sha256.Sum256(b)
	return encodeName(sum[:10])
}

func encodeName(random []byte) string {
	const alphabet = "bcdfghjklmnpqrstvwxz2456789"
	out := make([]byte, len(random))
	for i, b := range random {
		out[i] = alphabet[int(b)%len(alphabet)]
	}
	return string(out)
}

// findCurrent makes sure the template of the Deployment has its replica set,
// with the highest revision.
func (r *rollout) findCurrent() {
	hash := templateHash(&r.d.Spec.Template)
	last := 0
	for _, rs := range r.t.ReplicaSets.List() {
		if rs.Deployment != r.d.Metadata.Name {
			continue
		}
		last = max(last, rs.Revision)
		if rs.Hash == hash {
			r.current = rs
		}
	}
	switch {
	case r.current == nil:
		tpl := r.d.Spec.Template
		rs := &store.ReplicaSet{Name: r.d.Metadata.Name + "-" + hash, Deployment: r.d.Metadata.Name, Hash: hash, Revision: last + 1, Template: &tpl, CreatedAt: r.now}
		r.t.ReplicaSets.Put(rs.Name, rs)
		r.current = rs
	case r.current.Revision < last:
		// An old template came back: it is the newest revision now. That it
		// worked once does not count when it comes from a manifest.
		r.t.ReplicaSets.Modify(r.current.Name, func(rs *store.ReplicaSet) {
			rs.Revision, rs.Proven = last+1, rs.Proven && r.d.Status.Rollout.RolledBackTo == rs.Hash
		})
	}
	r.load()
}

func (r *rollout) load() {
	r.sets = slices.DeleteFunc(r.t.ReplicaSets.List(), func(rs *store.ReplicaSet) bool { return rs.Deployment != r.d.Metadata.Name })
	slices.SortFunc(r.sets, func(a, b *store.ReplicaSet) int { return cmp.Compare(a.Revision, b.Revision) })
	r.current = r.t.ReplicaSets.Get(r.current.Name)
}

func (r *rollout) count() {
	r.pods = map[string]podCount{}
	minReady := time.Duration(r.d.Spec.MinReadySeconds) * time.Second
	for _, p := range r.t.Pods.List() {
		if p.Deployment != r.d.Metadata.Name {
			continue
		}
		n := r.pods[p.ReplicaSet]
		if p.Deleting() {
			n.terminating++
		} else {
			n.live++
		}
		if at, ready := p.AvailableAt(minReady); ready {
			n.ready++
			if left := at.Sub(r.now); left > 0 {
				r.again = earliest(r.again, left)
			} else {
				n.available++
			}
		}
		r.pods[p.ReplicaSet] = n
	}
}

func (r *rollout) scale(rs *store.ReplicaSet, n int) {
	if rs.Replicas == n {
		return
	}
	verb := "up"
	if n < rs.Replicas {
		verb = "down"
	}
	r.say(journal.Normal, "ScalingReplicaSet", r.object, "Scaled %s %s from %d to %d", verb, rs.Name, rs.Replicas, n)
	r.t.ReplicaSets.Modify(rs.Name, func(rs *store.ReplicaSet) { rs.Replicas = n })
	r.load()
}

func (r *rollout) old() []*store.ReplicaSet {
	return slices.DeleteFunc(slices.Clone(r.sets), func(rs *store.ReplicaSet) bool { return rs.Name == r.current.Name })
}

func (r *rollout) total() (n int) {
	for _, rs := range r.sets {
		n += rs.Replicas
	}
	return n
}

// occupied counts an old pod until it is on its way out, and not only until its
// replica set was told to shrink. The surge is memory, so it must be real.
func (r *rollout) occupied() (n int) {
	for _, rs := range r.sets {
		n += max(rs.Replicas, r.pods[rs.Name].live)
	}
	return n
}

// limits of a rolling update. With Recreate every replica must be available.
func (r *rollout) limits() (surge, unavailable int) {
	u := r.d.Spec.Strategy.RollingUpdate
	if u == nil {
		return 0, 0
	}
	surge, unavailable = u.MaxSurge.Of(r.d.Replicas(), true), u.MaxUnavailable.Of(r.d.Replicas(), false)
	if surge == 0 && unavailable == 0 {
		unavailable = 1 // percentages of a small number can round to nothing
	}
	return surge, unavailable
}

// roll moves both sides of a rolling update by as much as the limits allow
// now. The next change of a pod brings it back here for the next step.
//
// One simplification: when the replica count changes in the middle of a
// rollout, only the new revision grows. Kubernetes splits it between both.
func (r *rollout) roll() {
	want := r.d.Replicas()
	surge, unavailable := r.limits()
	switch room := want + surge - r.occupied(); {
	case r.current.Replicas > want:
		r.scale(r.current, want)
	case r.current.Replicas < want && room > 0:
		r.scale(r.current, r.current.Replicas+min(room, want-r.current.Replicas))
	}

	// Old pods that do not serve anyway go first. New pods that are not
	// available yet count as missing, or a broken revision would eat the old one.
	minAvailable := want - unavailable
	removable := r.total() - minAvailable - (r.current.Replicas - r.pods[r.current.Name].available)
	for _, rs := range r.old() {
		if n := min(rs.Replicas-r.pods[rs.Name].available, removable); n > 0 {
			r.scale(rs, rs.Replicas-n)
			removable -= n
		}
	}
	available := 0
	for _, n := range r.pods {
		available += n.available
	}
	spare := min(available-minAvailable, removable)
	for _, rs := range r.old() {
		if n := min(rs.Replicas, spare); n > 0 {
			r.scale(rs, rs.Replicas-n)
			spare -= n
		}
	}
}

// recreate waits for the last old pod to be gone, so two revisions never share
// a volume.
func (r *rollout) recreate() {
	busy := false
	for _, rs := range r.old() {
		r.scale(rs, 0)
		n := r.pods[rs.Name]
		busy = busy || n.live+n.terminating > 0
	}
	if !busy {
		r.scale(r.current, r.d.Replicas())
	}
}

// follow tracks the progress of the rollout and gives up at the deadline.
func (r *rollout) follow() {
	oldPods := 0
	for _, rs := range r.old() {
		oldPods += max(rs.Replicas, r.pods[rs.Name].live)
	}
	available := r.pods[r.current.Name].available
	p := r.d.Status.Rollout
	if p.Hash != r.current.Hash {
		next := store.Rollout{Hash: r.current.Hash, ProgressAt: r.now, FewestOld: oldPods, FailedHash: p.FailedHash}
		if p.RolledBackTo == next.Hash {
			next.RolledBackTo = next.Hash
		}
		p = next
	}
	p.Revision = r.current.Revision
	done := r.current.Replicas == r.d.Replicas() && available >= r.d.Replicas() && oldPods == 0
	if done && r.d.Replicas() > 0 && !r.current.Proven {
		r.t.ReplicaSets.Modify(r.current.Name, func(rs *store.ReplicaSet) { rs.Proven = true })
		r.load()
	}
	if done && !p.Complete {
		p.Complete, p.Expired = true, false
		r.say(journal.Normal, "RolloutComplete", r.object, "Revision %d (%s) is complete", p.Revision, p.Hash)
	}
	if done {
		r.cleanHistory()
	}
	if !p.Complete {
		if available > p.BestAvailable || oldPods < p.FewestOld {
			p.ProgressAt, p.Expired = r.now, false
		}
		p.BestAvailable, p.FewestOld = max(p.BestAvailable, available), min(p.FewestOld, oldPods)
	}
	deadline := time.Duration(*r.d.Spec.ProgressDeadlineSeconds) * time.Second
	expired := false
	if !p.Complete && !p.Expired {
		left := p.ProgressAt.Add(deadline).Sub(r.now)
		expired = left <= 0
		r.again = earliest(r.again, max(left, 0))
	}
	p.Expired = p.Expired || expired
	r.modify(func(d *store.Deployment) { d.Status.Rollout = p })
	if expired {
		r.say(journal.Warning, "ProgressDeadlineExceeded", r.object, "Revision %d (%s) made no progress in %s", p.Revision, p.Hash, deadline)
		// The revision of a rollback worked before, so the cause is somewhere
		// else and an even older one would not help.
		if p.RolledBackTo == "" {
			r.rollBack()
		}
	}
}

// rollBack returns to the last revision that worked, if there is one.
// Kubernetes only reports the deadline and leaves this to a person or a tool.
func (r *rollout) rollBack() {
	var target *store.ReplicaSet
	for _, rs := range r.old() {
		if rs.Proven {
			target = rs
		}
	}
	if target == nil {
		return
	}
	r.say(journal.Warning, "RolledBack", r.object, "Back to revision %d (%s)", target.Revision, target.Hash)
	failed := r.current.Hash
	r.modify(func(d *store.Deployment) {
		d.Spec.Template = *target.Template
		if target.Template.Claim() != "" {
			// The failed revision may have had no volume, and then other rules.
			replicas := min(d.Replicas(), 1)
			d.Spec.Strategy, d.Spec.Replicas, d.OnDemand = manifest.DeploymentStrategy{Type: manifest.Recreate}, &replicas, 1
		}
		d.Generation++
		d.Status.Rollout.FailedHash, d.Status.Rollout.RolledBackTo = failed, target.Hash
	})
}

// cleanHistory drops the oldest revisions without pods.
func (r *rollout) cleanHistory() {
	old := slices.DeleteFunc(r.old(), func(rs *store.ReplicaSet) bool {
		n := r.pods[rs.Name]
		return rs.Replicas+n.live+n.terminating > 0
	})
	for _, rs := range old[:max(0, len(old)-*r.d.Spec.RevisionHistoryLimit)] {
		r.t.ReplicaSets.Delete(rs.Name)
	}
	r.load()
}

func (r *rollout) report() {
	s := r.d.Status
	s.Replicas, s.ReadyReplicas, s.AvailableReplicas = 0, 0, 0
	for _, n := range r.pods {
		s.Replicas += n.live
		s.ReadyReplicas += n.ready
		s.AvailableReplicas += n.available
	}
	s.UpdatedReplicas = r.pods[r.current.Name].live
	s.UnavailableReplicas = max(0, r.total()-s.AvailableReplicas)

	_, unavailable := r.limits()
	c := store.Condition{Type: store.Available, Status: s.AvailableReplicas >= r.d.Replicas()-unavailable, Reason: "MinimumReplicasAvailable", Since: r.now}
	if !c.Status {
		c.Reason = "MinimumReplicasUnavailable"
	}
	s.Conditions = store.SetCondition(s.Conditions, c)

	c = store.Condition{Type: store.Progressing, Status: !s.Rollout.Expired, Reason: "ReplicaSetUpdated", Message: r.current.Name, Since: r.now}
	switch {
	case s.Rollout.Complete:
		c.Reason = "NewReplicaSetAvailable"
	case s.Rollout.Expired:
		c.Reason = "ProgressDeadlineExceeded"
	}
	s.Conditions = store.SetCondition(s.Conditions, c)
	// A rollback in this pass changed the spec again: the next pass observes it.
	if templateHash(&r.d.Spec.Template) == r.current.Hash {
		s.ObservedGeneration = r.d.Generation
	}
	r.modify(func(d *store.Deployment) { d.Status = s })
}
