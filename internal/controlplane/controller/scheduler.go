package controller

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/journal"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/store"
)

const scheduleAll = "all" // the budget is shared, so there is a single key

func (c *Cluster) schedulerLoop() *loop {
	l := newLoop("scheduler", 1)
	l.all = func(*store.Tables) []string { return []string{scheduleAll} }
	l.affected = func(ch store.Change) []string {
		if either[store.Pod](ch) != nil || either[manifest.Claim](ch) != nil {
			return []string{scheduleAll}
		}
		return nil
	}
	l.reconcile = func(context.Context, string) (time.Duration, error) {
		return 0, c.update(func(t *store.Tables, say say) error {
			schedule(t, c.Config.MemoryBudget, say)
			return nil
		})
	}
	return l
}

// MemoryInUse adds up the limits of the pods that hold memory. A pod holds it
// from the moment it is scheduled until its container is gone, also while it
// waits to restart.
func MemoryInUse(t *store.Tables) int64 {
	var used int64
	for _, p := range t.Pods.List() {
		if p.Scheduled {
			used += p.Memory()
		}
	}
	return used
}

// schedule admits waiting pods, oldest first, while they fit. A small pod may
// pass a large one that does not fit, as in Kubernetes.
func schedule(t *store.Tables, budget int64, say say) {
	used := MemoryInUse(t)
	holder := map[string]string{} // claim to pod
	var waiting []*store.Pod
	for _, p := range t.Pods.List() {
		switch {
		case p.Scheduled && p.Template.Claim() != "":
			holder[p.Template.Claim()] = p.Name
		case !p.Scheduled && !p.Deleting():
			waiting = append(waiting, p)
		}
	}
	slices.SortFunc(waiting, func(a, b *store.Pod) int { return cmp.Compare(a.Sequence, b.Sequence) })
	for _, p := range waiting {
		claim, need := p.Template.Claim(), p.Memory()
		var problem string
		switch {
		case claim != "" && t.Claims.Get(claim) == nil:
			problem = fmt.Sprintf("persistentvolumeclaim %q not found", claim)
		case claim != "" && holder[claim] != "":
			// ReadWriteOnce means one node, and here every pod is its own node.
			problem = fmt.Sprintf("volume %q is in use by pod %s", claim, holder[claim])
		case need > budget:
			problem = fmt.Sprintf("Insufficient memory: needs %s, more than the %s of the whole cluster", manifest.FormatMemory(need), manifest.FormatMemory(budget))
		case used+need > budget:
			problem = fmt.Sprintf("Insufficient memory: needs %s, %s of %s are free", manifest.FormatMemory(need), manifest.FormatMemory(budget-used), manifest.FormatMemory(budget))
		}
		if problem != "" {
			if p.Reason != store.ReasonUnschedulable {
				say(journal.Warning, "FailedScheduling", "Pod/"+p.Name, "%s", problem)
			}
			t.Pods.Modify(p.Name, func(p *store.Pod) { p.Reason, p.Message = store.ReasonUnschedulable, problem })
			continue
		}
		used += need
		if claim != "" {
			holder[claim] = p.Name
		}
		t.Pods.Modify(p.Name, func(p *store.Pod) {
			p.Scheduled, p.Reason, p.Message = true, store.ReasonCreating, ""
		})
		say(journal.Normal, "Scheduled", "Pod/"+p.Name, "Reserved %s, %s of %s are free", manifest.FormatMemory(need), manifest.FormatMemory(budget-used), manifest.FormatMemory(budget))
	}
}
