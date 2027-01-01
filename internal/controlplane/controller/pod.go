package controller

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/host"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/journal"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/store"
)

// Starting a pod may wait for the download of its image, so the pod loop has
// many workers. Each pod is still handled by one worker at a time.
const podWorkers = 32

// createTimeout covers the download and the compilation of a large image.
const createTimeout = 3 * time.Minute

func (c *Cluster) podLoop() *loop {
	l := newLoop("pod", podWorkers)
	l.all = func(t *store.Tables) []string { return names(t.Pods.List(), podName) }
	l.affected = func(ch store.Change) []string {
		if p := either[store.Pod](ch); p != nil {
			return []string{p.Name}
		}
		var keys []string
		collect := func(want func(*store.Pod) bool) {
			c.Store.View(func(t *store.Tables) {
				for _, p := range t.Pods.List() {
					if want(p) {
						keys = append(keys, p.Name)
					}
				}
			})
		}
		switch {
		case either[manifest.ConfigMap](ch) != nil:
			collect(func(p *store.Pod) bool { return p.Reason == store.ReasonConfigError })
		case either[store.Endpoints](ch) != nil:
			collect((*store.Pod).Deleting)
		}
		return keys
	}
	l.reconcile = c.reconcilePod
	return l
}

func (c *Cluster) reconcilePod(ctx context.Context, name string) (time.Duration, error) {
	var p *store.Pod
	c.Store.View(func(t *store.Tables) { p = t.Pods.Get(name) })
	switch {
	case p == nil:
		return 0, nil
	case p.Deleting():
		return c.finish(p)
	case p.Unreachable:
		return 0, nil // nobody would hear it, and the node controller decides
	case p.State == store.PodWaiting && p.Scheduled:
		if wait := time.Until(p.RetryAt); wait > 0 {
			return wait, nil
		}
		return 0, c.start(ctx, p)
	case p.State == store.PodRunning && p.Unhealthy != "":
		c.Host.Terminate(name, grace(p))
	}
	return 0, nil
}

// grace is zero for a pod that cannot hear that it should stop. Its connections
// must end, or the queue would keep giving it messages.
func grace(p *store.Pod) time.Duration {
	if p.Unreachable {
		return 0
	}
	return time.Duration(*p.Template.Spec.TerminationGracePeriodSeconds) * time.Second
}

// start runs a new container for the pod.
func (c *Cluster) start(ctx context.Context, p *store.Pod) error {
	var spec host.Spec
	var problem error
	c.Store.View(func(t *store.Tables) { spec, problem = hostSpec(t, p) })
	if problem != nil {
		// Only a change of the ConfigMap can fix this, and that wakes the pod.
		return c.update(func(t *store.Tables, say say) error {
			if p.Reason != store.ReasonConfigError {
				say(journal.Warning, "Failed", "Pod/"+p.Name, "%v", problem)
			}
			t.Pods.Modify(p.Name, func(p *store.Pod) { p.Reason, p.Message = store.ReasonConfigError, problem.Error() })
			return nil
		})
	}
	limited, cancel := context.WithTimeout(ctx, createTimeout)
	defer cancel()
	c.creating.Store(p.Name, cancel)
	defer c.creating.Delete(p.Name)
	gone := false
	err := c.Store.Update(func(t *store.Tables) error {
		// From here on, stopCreating sees every request to delete the pod.
		if now := t.Pods.Get(p.Name); now == nil || now.Deleting() {
			gone = true
			return nil
		}
		t.Pods.Modify(p.Name, func(p *store.Pod) {
			p.State, p.Reason, p.Message = store.PodCreating, store.ReasonCreating, ""
			p.StartedAt, p.Started, p.Ready, p.Unhealthy = time.Time{}, false, false, ""
			p.Starts++
		})
		return nil
	})
	if err != nil || gone {
		return err // the change that deleted it wakes the pod again
	}
	// The pod must be on disk before it exists, or a control plane that dies
	// now would not recognize it later.
	if err = c.Store.Flush(); err == nil {
		err = c.Host.Create(limited, spec)
	}
	switch {
	case ctx.Err() != nil:
		return nil // stopping: the next control plane finds out how it ended
	case err != nil:
		return c.ended(p.Name, store.Exit{Code: -1, Reason: store.ReasonStartError, Message: err.Error(), At: time.Now()})
	}
	return c.markRunning(p.Name, time.Now())
}

// stopCreating ends the creation of the pods that are deleted meanwhile. The
// worker of such a pod waits for its image, and its memory and its volume are
// not free before that ends.
func (c *Cluster) stopCreating(changes []store.Change) {
	for _, ch := range changes {
		p := either[store.Pod](ch)
		if p == nil || ch.New != nil && !p.Deleting() {
			continue
		}
		if cancel, ok := c.creating.Load(p.Name); ok {
			cancel.(context.CancelFunc)()
		}
	}
}

// markRunning is called for the return of Create and for the started event,
// whichever comes first. A container that already ended is not Creating.
func (c *Cluster) markRunning(name string, at time.Time) error {
	return c.update(func(t *store.Tables, say say) error {
		if p := t.Pods.Get(name); p == nil || p.State != store.PodCreating {
			return nil
		}
		t.Pods.Modify(name, func(p *store.Pod) { p.State, p.Reason, p.StartedAt = store.PodRunning, "", at })
		say(journal.Normal, "Started", "Pod/"+name, "Started container")
		return nil
	})
}

// ended records the end of a container: the pod goes away if it was being
// deleted and restarts otherwise.
func (c *Cluster) ended(name string, exit store.Exit) error {
	gone := false
	err := c.update(func(t *store.Tables, say say) error {
		p := t.Pods.Get(name)
		if p == nil || p.State == store.PodWaiting {
			return nil
		}
		if p.Deleting() {
			gone = true
			t.Pods.Delete(name)
			say(journal.Normal, "Killed", "Pod/"+name, "Container stopped")
			return nil
		}
		exit.StartedAt = p.StartedAt
		if p.Unhealthy != "" {
			exit.Message = strings.TrimSuffix(p.Unhealthy+". "+exit.Message, ". ")
		}
		t.Pods.Modify(name, func(p *store.Pod) { c.restartLater(p, exit) })
		p = t.Pods.Get(name)
		severity := journal.Warning
		if exit.Reason == host.Completed {
			severity = journal.Normal
		}
		say(severity, "Exited", "Pod/"+name, "%s", strings.TrimSpace(fmt.Sprintf("Container ended with code %d (%s). %s", exit.Code, exit.Reason, exit.Message)))
		if wait := p.RetryAt.Sub(exit.At); wait > 0 {
			say(journal.Warning, "BackOff", "Pod/"+name, "Restart number %d in %s", p.Restarts, wait)
		}
		return nil
	})
	if gone {
		c.Output.Forget(name)
	}
	return err
}

// restartLater applies the back-off of Kubernetes: the first restart is
// immediate, the next ones wait twice as long each time, and a container that
// ran well for long enough starts over.
func (c *Cluster) restartLater(p *store.Pod, exit store.Exit) {
	if !p.StartedAt.IsZero() && exit.At.Sub(p.StartedAt) >= 2*c.Config.RestartBackoffMax {
		p.Backoff = 0
	}
	p.State, p.Ready, p.Started, p.Unhealthy = store.PodWaiting, false, false, ""
	p.Restarts++
	p.LastExit = &exit
	p.RetryAt = exit.At.Add(p.Backoff)
	p.Reason, p.Message = store.ReasonCreating, ""
	if p.Backoff > 0 {
		p.Reason = store.ReasonCrashLoop
		p.Message = fmt.Sprintf("back-off %s restarting the container, last exit %s with code %d", p.Backoff, exit.Reason, exit.Code)
	}
	p.Backoff = min(max(2*p.Backoff, c.Config.RestartBackoff), c.Config.RestartBackoffMax)
}

// finish takes a deleted pod out of its services, then out of the host.
func (c *Cluster) finish(p *store.Pod) (time.Duration, error) {
	if p.State == store.PodWaiting {
		if err := c.Store.Update(func(t *store.Tables) error { t.Pods.Delete(p.Name); return nil }); err != nil {
			return 0, err
		}
		c.Output.Forget(p.Name) // last, because it wakes who follows the output
		return 0, nil
	}
	if p.ReleasedAt.IsZero() {
		free := false
		c.Store.View(func(t *store.Tables) { free = released(t, p) })
		if !free {
			return 0, nil // the change of the endpoints wakes the pod
		}
		return 0, c.update(func(t *store.Tables, say say) error {
			t.Pods.Modify(p.Name, func(p *store.Pod) { p.ReleasedAt = time.Now() })
			say(journal.Normal, "Killing", "Pod/"+p.Name, "Stopping container")
			return nil
		})
	}
	c.Host.Terminate(p.Name, grace(p))
	return 0, nil
}

// hostSpec resolves the template into what the host needs.
func hostSpec(t *store.Tables, p *store.Pod) (host.Spec, error) {
	c := p.Template.Container()
	env := map[string]string{"POD_NAME": p.Name}
	for _, from := range c.EnvFrom {
		m := t.ConfigMaps.Get(from.ConfigMapRef.Name)
		if m == nil {
			return host.Spec{}, fmt.Errorf("configmap %q not found", from.ConfigMapRef.Name)
		}
		maps.Copy(env, m.Data)
	}
	for _, e := range c.Env {
		value := expand(e.Value, env)
		if e.ValueFrom != nil {
			ref := e.ValueFrom.ConfigMapKeyRef
			m := t.ConfigMaps.Get(ref.Name)
			if m == nil {
				return host.Spec{}, fmt.Errorf("configmap %q not found", ref.Name)
			}
			v, ok := m.Data[ref.Key]
			if !ok {
				return host.Spec{}, fmt.Errorf("configmap %q has no key %q", ref.Name, ref.Key)
			}
			value = v
		}
		env[e.Name] = value
	}
	args := slices.Clone(c.Args)
	for i := range args {
		args[i] = expand(args[i], env)
	}
	spec := host.Spec{Name: p.Name, Image: p.Template.Image(), Args: args, Env: env, MemoryMiB: p.Memory() >> 20, Labels: p.Labels,
		Services: names(t.Services.List(), serviceName), Node: p.Node, Egress: p.Template.Egress()}
	if claim := p.Template.Claim(); claim != "" {
		spec.Volume = &host.Volume{Name: claim, Path: c.VolumeMounts[0].MountPath}
	}
	return spec, nil
}

// expand replaces $(NAME) by a variable defined before, as Kubernetes does in
// values and arguments. An unknown name stays as it is and $$ is a dollar.
func expand(s string, env map[string]string) string {
	var b strings.Builder
	for {
		i := strings.IndexByte(s, '$')
		if i < 0 || i == len(s)-1 {
			return b.String() + s
		}
		b.WriteString(s[:i])
		s = s[i:]
		end := strings.IndexByte(s, ')')
		switch {
		case s[1] == '$':
			b.WriteByte('$')
			s = s[2:]
		case s[1] == '(' && end > 0:
			if v, ok := env[s[2:end]]; ok {
				b.WriteString(v)
			} else {
				b.WriteString(s[:end+1])
			}
			s = s[end+1:]
		default:
			b.WriteByte('$')
			s = s[1:]
		}
	}
}
