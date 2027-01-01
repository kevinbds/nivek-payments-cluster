package controller

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/journal"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/store"
)

const scheduleAll = "all" // the memory is shared, so there is a single key

func (c *Cluster) schedulerLoop() *loop {
	l := newLoop("scheduler", 1)
	l.all = func(*store.Tables) []string { return []string{scheduleAll} }
	l.affected = func(ch store.Change) []string {
		if either[store.Pod](ch) != nil || either[manifest.Claim](ch) != nil || either[store.Node](ch) != nil {
			return []string{scheduleAll}
		}
		return nil
	}
	l.reconcile = func(context.Context, string) (time.Duration, error) {
		return 0, c.update(func(t *store.Tables, say say) error {
			schedule(t, say)
			return nil
		})
	}
	return l
}

// MemoryInUse adds up the limits of the pods that hold memory, by node. A pod
// holds it from the moment it is scheduled until its container is gone, also
// while it waits to restart.
func MemoryInUse(t *store.Tables) map[string]int64 {
	used := map[string]int64{}
	for _, p := range t.Pods.List() {
		if p.Scheduled {
			used[p.NodeName()] += p.Memory()
		}
	}
	return used
}

// schedule gives a node to the waiting pods, oldest first, while they fit. A
// small pod may pass a large one that does not fit, as in Kubernetes.
func schedule(t *store.Tables, say say) {
	nodes, used := t.Nodes.List(), MemoryInUse(t)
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
		var node *store.Node
		var problem string
		switch {
		case claim != "" && t.Claims.Get(claim) == nil:
			problem = fmt.Sprintf("persistentvolumeclaim %q not found", claim)
		case claim != "" && holder[claim] != "":
			// ReadWriteOnce means one node, and two programs on it that write to
			// one directory would still corrupt it.
			problem = fmt.Sprintf("volume %q is in use by pod %s", claim, holder[claim])
		default:
			node, problem = choose(p, nodes, used)
		}
		if problem != "" {
			if p.Reason != store.ReasonUnschedulable {
				say(journal.Warning, "FailedScheduling", "Pod/"+p.Name, "%s", problem)
			}
			t.Pods.Modify(p.Name, func(p *store.Pod) { p.Reason, p.Message = store.ReasonUnschedulable, problem })
			continue
		}
		used[node.Name] += need
		if claim != "" {
			holder[claim] = p.Name
		}
		t.Pods.Modify(p.Name, func(p *store.Pod) {
			p.Scheduled, p.Reason, p.Message = true, store.ReasonCreating, ""
			if node.Name != store.LocalNode {
				p.Node = node.Name
			}
		})
		where := ""
		if len(nodes) > 1 {
			where = " on node " + node.Name
		}
		say(journal.Normal, "Scheduled", "Pod/"+p.Name, "Reserved %s%s, %s of %s are free", manifest.FormatMemory(need), where, manifest.FormatMemory(node.Memory-used[node.Name]), manifest.FormatMemory(node.Memory))
	}
}

// choose returns the node that the pod prefers among the ones that can take it,
// or why there is none. Without a preference the pod stays on this device:
// another one may leave at any time.
func choose(p *store.Pod, nodes []*store.Node, used map[string]int64) (best *store.Node, problem string) {
	highest, problems := 0, map[string]int{}
	for _, n := range nodes {
		if why := unfit(p, n, used[n.Name]); why != "" {
			problem = why
			problems[why]++
			continue
		}
		score := p.Template.Spec.Preference(n.Labels)
		if best == nil || score > highest || score == highest && n.Name == store.LocalNode {
			best, highest = n, score
		}
	}
	switch {
	case best != nil:
		return best, ""
	case len(nodes) == 1:
		return nil, problem
	}
	var reasons []string
	for _, why := range slices.Sorted(maps.Keys(problems)) {
		reasons = append(reasons, fmt.Sprintf("%d %s", problems[why], why))
	}
	return nil, fmt.Sprintf("0/%d nodes are available: %s", len(nodes), strings.Join(reasons, "; "))
}

// unfit says why a node cannot take the pod, or "".
func unfit(p *store.Pod, n *store.Node, used int64) string {
	need := p.Memory()
	if taint := p.Template.Spec.Untolerated(n.Taints); taint != nil {
		return fmt.Sprintf("had untolerated taint %s", taint.Key)
	}
	switch s := p.Template.Spec.NodeSelector; {
	case len(s) > 0 && !manifest.Matches(s, n.Labels):
		return "didn't match the node selector of the pod"
	case p.Template.Claim() != "" && n.Name != store.LocalNode:
		return "has no disk of the cluster"
	case need > n.Memory:
		return fmt.Sprintf("Insufficient memory: needs %s, more than the %s of the whole %s", manifest.FormatMemory(need), manifest.FormatMemory(n.Memory), whole(n))
	case used+need > n.Memory:
		return fmt.Sprintf("Insufficient memory: needs %s, %s of %s are free", manifest.FormatMemory(need), manifest.FormatMemory(n.Memory-used), manifest.FormatMemory(n.Memory))
	}
	return ""
}

func whole(n *store.Node) string {
	if n.Name == store.LocalNode {
		return "cluster"
	}
	return "node"
}
