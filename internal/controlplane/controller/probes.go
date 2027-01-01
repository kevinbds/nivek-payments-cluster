package controller

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/journal"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/store"
)

// probers has one prober per running container.
type probers struct {
	mu     sync.Mutex
	wg     sync.WaitGroup
	active map[string]*prober
}

type prober struct {
	starts int // which container of the pod
	cancel context.CancelFunc
}

func (c *Cluster) probeLoop() *loop {
	l := newLoop("probe", 1)
	l.all = func(t *store.Tables) []string { return names(t.Pods.List(), podName) }
	l.affected = func(ch store.Change) []string {
		if p := either[store.Pod](ch); p != nil {
			return []string{p.Name}
		}
		return nil
	}
	l.reconcile = func(ctx context.Context, name string) (time.Duration, error) {
		c.reconcileProber(ctx, name)
		return 0, nil
	}
	l.stop = func() {
		c.probers.mu.Lock()
		for _, p := range c.probers.active {
			p.cancel()
		}
		c.probers.mu.Unlock()
		c.probers.wg.Wait()
	}
	return l
}

// reconcileProber keeps a prober running exactly while the container runs.
func (c *Cluster) reconcileProber(ctx context.Context, name string) {
	var p *store.Pod
	c.Store.View(func(t *store.Tables) { p = t.Pods.Get(name) })
	wanted := p != nil && p.State == store.PodRunning && p.Unhealthy == "" && !p.Deleting()

	c.probers.mu.Lock()
	defer c.probers.mu.Unlock()
	current := c.probers.active[name]
	if current != nil && (!wanted || current.starts != p.Starts) {
		current.cancel()
		delete(c.probers.active, name)
		current = nil
	}
	if !wanted || current != nil {
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	c.probers.active[name] = &prober{starts: p.Starts, cancel: cancel}
	c.probers.wg.Go(func() { c.probe(ctx, p) })
}

// probe runs the probes of one container until ctx ends. Liveness and
// readiness only begin after the startup probe passed.
func (c *Cluster) probe(ctx context.Context, p *store.Pod) {
	container := p.Template.Container()
	if !p.Started {
		if container.StartupProbe != nil && !c.waitStartup(ctx, p, container) {
			return
		}
		c.setHealth(ctx, p, func(p *store.Pod, _ say) {
			p.Started = true
			if container.ReadinessProbe == nil {
				p.Ready, p.ReadyAt = true, time.Now()
			}
		})
	}
	var wg sync.WaitGroup
	defer wg.Wait()
	if container.LivenessProbe != nil {
		wg.Go(func() {
			c.repeat(ctx, p, container, container.LivenessProbe, true, func(_ bool, detail string) bool {
				c.fail(ctx, p, store.ReasonLivenessFailed, "Liveness probe failed: "+detail)
				return false
			}, nil)
		})
	}
	if container.ReadinessProbe != nil {
		wg.Go(func() { c.watchReadiness(ctx, p, container) })
	}
}

func (c *Cluster) waitStartup(ctx context.Context, p *store.Pod, container *manifest.Container) (passed bool) {
	c.repeat(ctx, p, container, container.StartupProbe, false, func(ok bool, _ string) bool {
		passed = ok
		return false
	}, func(failures int, detail string) bool {
		if failures < container.StartupProbe.FailureThreshold {
			return true
		}
		c.fail(ctx, p, store.ReasonStartupFailed, "Startup probe failed: "+detail)
		return false
	})
	return passed
}

func (c *Cluster) watchReadiness(ctx context.Context, p *store.Pod, container *manifest.Container) {
	c.repeat(ctx, p, container, container.ReadinessProbe, p.Ready, func(ok bool, detail string) bool {
		if ok {
			return c.setHealth(ctx, p, func(p *store.Pod, say say) {
				p.Ready, p.ReadyAt, p.Reason, p.Message = true, time.Now(), "", ""
				say(journal.Normal, "Ready", "Pod/"+p.Name, "Readiness probe passed")
			})
		}
		return c.setHealth(ctx, p, func(p *store.Pod, say say) {
			p.Ready, p.Reason, p.Message = false, store.ReasonReadinessFailed, detail
			say(journal.Warning, "Unhealthy", "Pod/"+p.Name, "Readiness probe failed: %s", detail)
		})
	}, func(_ int, detail string) bool {
		// A pod that was never ready shows why, without an event per attempt.
		return c.setHealth(ctx, p, func(p *store.Pod, _ say) {
			if !p.Ready {
				p.Reason, p.Message = store.ReasonReadinessFailed, detail
			}
		})
	})
}

// repeat runs a probe every period. changed is called when the result crosses
// its threshold and differs from the last state; failed, if any, is called for
// each failure. Both return false to stop.
func (c *Cluster) repeat(ctx context.Context, p *store.Pod, container *manifest.Container, probe *manifest.Probe, state bool,
	changed func(ok bool, detail string) bool, failed func(failures int, detail string) bool) {
	timer := time.NewTimer(time.Duration(probe.InitialDelaySeconds) * time.Second)
	defer timer.Stop()
	successes, failures := 0, 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		err := c.check(ctx, p.Name, container, probe)
		if ctx.Err() != nil {
			return
		}
		if err != nil && c.silent(p.Node) {
			timer.Reset(time.Duration(probe.PeriodSeconds) * time.Second)
			continue
		}
		if err == nil {
			successes, failures = successes+1, 0
			if !state && successes >= probe.SuccessThreshold {
				state = true
				if !changed(true, "") {
					return
				}
			}
		} else {
			successes, failures = 0, failures+1
			if failed != nil && !failed(failures, err.Error()) {
				return
			}
			if state && failures >= probe.FailureThreshold {
				state = false
				if !changed(false, err.Error()) {
					return
				}
			}
		}
		timer.Reset(time.Duration(probe.PeriodSeconds) * time.Second)
	}
}

// check runs a probe once.
func (c *Cluster) check(ctx context.Context, pod string, container *manifest.Container, probe *manifest.Probe) error {
	ctx, cancel := context.WithTimeout(ctx, time.Duration(probe.TimeoutSeconds)*time.Second)
	defer cancel()
	if probe.TCPSocket != nil {
		port, _ := container.ResolvePort(probe.TCPSocket.Port)
		conn, err := c.Host.Dial(ctx, pod+".pod", port)
		if err != nil {
			return err
		}
		return conn.Close()
	}
	port, _ := container.ResolvePort(probe.HTTPGet.Port)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+net.JoinHostPort(pod+".pod", strconv.Itoa(port))+probe.HTTPGet.Path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "cluster-probe")
	res, err := c.probes.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < 200 || res.StatusCode >= 400 {
		body, _ := io.ReadAll(io.LimitReader(res.Body, 200))
		return fmt.Errorf("HTTP status %d: %s", res.StatusCode, body)
	}
	return nil
}

// setHealth changes the pod only if it still runs the container that was
// probed: an answer may arrive after a restart, or after another probe decided
// to end the container. It returns false then.
func (c *Cluster) setHealth(ctx context.Context, probed *store.Pod, f func(*store.Pod, say)) (current bool) {
	err := c.update(func(t *store.Tables, say say) error {
		p := t.Pods.Get(probed.Name)
		current = ctx.Err() == nil && p != nil && p.Starts == probed.Starts && p.State == store.PodRunning && p.Unhealthy == ""
		if current {
			t.Pods.Modify(probed.Name, func(p *store.Pod) { f(p, say) })
		}
		return nil
	})
	return current && err == nil
}

// fail marks the container to be killed by the pod controller.
func (c *Cluster) fail(ctx context.Context, p *store.Pod, reason, detail string) {
	c.setHealth(ctx, p, func(p *store.Pod, say say) {
		p.Ready, p.Unhealthy, p.Reason, p.Message = false, detail, reason, detail
		say(journal.Warning, "Unhealthy", "Pod/"+p.Name, "%s", detail)
	})
}
