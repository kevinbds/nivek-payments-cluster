package controller

import (
	"context"
	"slices"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/store"
)

func (c *Cluster) endpointsLoop() *loop {
	l := newLoop("endpoints", 1)
	l.all = func(t *store.Tables) []string { return names(t.Services.List(), serviceName) }
	l.affected = func(ch store.Change) []string {
		if s := either[store.Service](ch); s != nil {
			return []string{s.Metadata.Name}
		}
		p := either[store.Pod](ch)
		if p == nil {
			return nil
		}
		old, _ := ch.Old.(*store.Pod)
		now, _ := ch.New.(*store.Pod)
		if serving(old) == serving(now) {
			return nil
		}
		var keys []string
		c.Store.View(func(t *store.Tables) {
			for _, s := range t.Services.List() {
				if manifest.Matches(s.Spec.Selector, p.Labels) {
					keys = append(keys, s.Metadata.Name)
				}
			}
		})
		return keys
	}
	l.reconcile = func(_ context.Context, name string) (time.Duration, error) { return 0, c.publish(name) }
	return l
}

func serving(p *store.Pod) bool { return p != nil && p.Ready && !p.Deleting() }

// publish tells the host which pods are behind a service. Endpoints in the
// store always mean "the host has this list": the pod controller relies on it
// to know that a pod gets no new connections.
func (c *Cluster) publish(name string) error {
	var service *store.Service
	var known *store.Endpoints
	pods := []string{}
	c.Store.View(func(t *store.Tables) {
		service, known = t.Services.Get(name), t.Endpoints.Get(name)
		if service == nil {
			return
		}
		for _, p := range t.Pods.List() {
			if serving(p) && manifest.Matches(service.Spec.Selector, p.Labels) {
				pods = append(pods, p.Name)
			}
		}
	})
	if service == nil {
		if err := c.Host.SetEndpoints(name, nil, nil); err != nil {
			return err
		}
		return c.Store.Update(func(t *store.Tables) error { t.Endpoints.Delete(name); return nil })
	}
	if known != nil && slices.Equal(known.Pods, pods) && slices.Equal(known.Ports, service.Spec.Ports) {
		return nil
	}
	if err := c.Host.SetEndpoints(name, service.Spec.Ports, pods); err != nil {
		return err
	}
	return c.Store.Update(func(t *store.Tables) error {
		t.Endpoints.Put(name, &store.Endpoints{Service: name, Ports: service.Spec.Ports, Pods: pods})
		return nil
	})
}

// released is true when no service sends new connections to a pod. Before the
// first publication after a restart the host may still have an old list.
func released(t *store.Tables, p *store.Pod) bool {
	for _, s := range t.Services.List() {
		if !manifest.Matches(s.Spec.Selector, p.Labels) {
			continue
		}
		if e := t.Endpoints.Get(s.Metadata.Name); e == nil || slices.Contains(e.Pods, p.Name) {
			return false
		}
	}
	return true
}
