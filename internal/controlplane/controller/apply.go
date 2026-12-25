package controller

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/store"
)

// ErrNotFound is returned for the name of an object that does not exist.
var ErrNotFound = errors.New("not found")

// Result says what Apply did to one object, with the words of kubectl.
type Result struct {
	Kind   string `json:"kind"`
	Name   string `json:"name"`
	Result string `json:"result"` // created, configured, unchanged or deleted
}

// Apply stores all objects or none. With prune, objects that are not in the
// list are deleted. It returns when the new state is on disk. The error is
// manifest.Problems when the objects do not fit the ones in the cluster.
func (c *Cluster) Apply(objects []manifest.Object, prune bool) ([]Result, error) {
	var results []Result
	err := c.Store.Update(func(t *store.Tables) error {
		a := applier{t: t, now: time.Now()}
		for _, o := range objects {
			a.apply(o)
		}
		if prune {
			a.prune(objects)
		}
		a.checkPorts(objects)
		a.checkAutoscalers(objects)
		results = a.results
		if len(a.problems) > 0 {
			return a.problems
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return results, c.Store.Flush()
}

type applier struct {
	t        *store.Tables
	now      time.Time
	results  []Result
	problems manifest.Problems
}

func (a *applier) apply(o manifest.Object) {
	result := "unchanged"
	switch v := o.Value.(type) {
	case *manifest.ConfigMap:
		result = put(&a.t.ConfigMaps, o.Name, v, func(old *manifest.ConfigMap) bool { return same(old, v) })
	case *manifest.Claim:
		result = put(&a.t.Claims, o.Name, v, func(old *manifest.Claim) bool { return same(old, v) })
	case *manifest.Service:
		s := &store.Service{Service: *v, CreatedAt: a.now}
		result = put(&a.t.Services, o.Name, s, func(old *store.Service) bool {
			s.CreatedAt = old.CreatedAt
			return same(old.Service, s.Service)
		})
	case *manifest.Autoscaler:
		s := &store.Autoscaler{Autoscaler: *v, CreatedAt: a.now}
		result = put(&a.t.Autoscalers, o.Name, s, func(old *store.Autoscaler) bool {
			s.CreatedAt, s.Status = old.CreatedAt, old.Status
			return same(old.Autoscaler, s.Autoscaler)
		})
	case *manifest.Deployment:
		result = a.deployment(o, v)
	}
	a.results = append(a.results, Result{o.Kind, o.Name, result})
}

// put stores v unless equal says that the old object already is the same.
func put[T any](table *store.Table[T], name string, v *T, equal func(old *T) bool) string {
	old := table.Get(name)
	if old != nil && equal(old) {
		return "unchanged"
	}
	table.Put(name, v)
	if old == nil {
		return "created"
	}
	return "configured"
}

// same compares what would be written to disk, where empty and absent are one.
func same(a, b any) bool {
	x, errX := json.Marshal(a)
	y, errY := json.Marshal(b)
	return errX == nil && errY == nil && bytes.Equal(x, y)
}

func (a *applier) deployment(o manifest.Object, v *manifest.Deployment) string {
	d := &store.Deployment{Deployment: *v, Generation: 1, CreatedAt: a.now, OnDemand: 1}
	old := a.t.Deployments.Get(o.Name)
	replicas := 1
	if old != nil {
		replicas = old.Replicas()
		d.Generation, d.CreatedAt, d.WantedAt, d.Status = old.Generation, old.CreatedAt, old.WantedAt, old.Status
		if !same(old.Spec.Selector, v.Spec.Selector) {
			a.problems = append(a.problems, o.Problem("spec.selector", "cannot change after the Deployment was created"))
		}
	}
	// The number in the file is for a cluster that is always on. With scale to
	// zero it is how many pods a request brings. Without a number the current
	// one stays, because an autoscaler or a person set it.
	switch n := v.Spec.Replicas; {
	case v.ScaleToZero() && n != nil:
		d.OnDemand = max(1, *n)
	case n != nil:
		replicas = *n
	}
	if v.ScaleToZero() && old == nil {
		replicas = 0
	}
	if v.Spec.Template.Claim() != "" {
		replicas = min(replicas, 1) // the current number is from before the volume
	}
	d.Spec.Replicas = &replicas
	return put(&a.t.Deployments, o.Name, d, func(old *store.Deployment) bool {
		if !same(old.Spec, d.Spec) {
			d.Generation++
			return false
		}
		return same(old.Metadata, d.Metadata) && old.OnDemand == d.OnDemand
	})
}

func (a *applier) prune(objects []manifest.Object) {
	keep := map[string]bool{}
	for _, o := range objects {
		keep[o.Kind+"/"+o.Name] = true
	}
	pruneTable(a, &a.t.Autoscalers, manifest.KindAutoscaler, keep, autoscalerName)
	pruneTable(a, &a.t.Deployments, manifest.KindDeployment, keep, deploymentName)
	pruneTable(a, &a.t.Services, manifest.KindService, keep, serviceName)
	pruneTable(a, &a.t.Claims, manifest.KindClaim, keep, func(c *manifest.Claim) string { return c.Metadata.Name })
	pruneTable(a, &a.t.ConfigMaps, manifest.KindConfigMap, keep, func(m *manifest.ConfigMap) string { return m.Metadata.Name })
}

func pruneTable[T any](a *applier, table *store.Table[T], kind string, keep map[string]bool, name func(*T) string) {
	for _, v := range table.List() {
		if n := name(v); !keep[kind+"/"+n] {
			table.Delete(n)
			a.results = append(a.results, Result{kind, n, "deleted"})
		}
	}
}

// checkPorts resolves the named ports of each service against the pods it
// selects. The number must be the same on both sides, see ServicePort.
func (a *applier) checkPorts(objects []manifest.Object) {
	files := map[string]manifest.Object{}
	for _, o := range objects {
		files[o.Kind+"/"+o.Name] = o
	}
	for _, s := range a.t.Services.List() {
		for _, d := range a.t.Deployments.List() {
			if !manifest.Matches(s.Spec.Selector, d.Spec.Template.Metadata.Labels) {
				continue
			}
			for i, p := range s.Spec.Ports {
				n, ok := d.Spec.Template.Container().ResolvePort(p.TargetPort)
				if ok && n == p.Port {
					continue
				}
				problem := fmt.Sprintf("port %d of Service %s targets %q, which must be port %d of the container of Deployment %s", p.Port, s.Metadata.Name, p.TargetPort.String(), p.Port, d.Metadata.Name)
				if o, inFile := files[manifest.KindService+"/"+s.Metadata.Name]; inFile {
					a.problems = append(a.problems, o.Problem(fmt.Sprintf("spec.ports[%d].targetPort", i), "%s", problem))
				} else if o, inFile := files[manifest.KindDeployment+"/"+d.Metadata.Name]; inFile {
					a.problems = append(a.problems, o.Problem("spec.template.spec.containers[0].ports", "%s", problem))
				}
			}
		}
	}
}

// checkAutoscalers refuses to scale a Deployment that has a volume.
func (a *applier) checkAutoscalers(objects []manifest.Object) {
	for _, h := range a.t.Autoscalers.List() {
		d := a.t.Deployments.Get(h.Spec.ScaleTargetRef.Name)
		if d == nil || d.Spec.Template.Claim() == "" {
			continue
		}
		for _, o := range objects {
			switch {
			case o.Kind == manifest.KindAutoscaler && o.Name == h.Metadata.Name:
				a.problems = append(a.problems, o.Problem("spec.scaleTargetRef.name", "Deployment %s has a persistentVolumeClaim and cannot be scaled: %s", d.Metadata.Name, manifest.OneWriter))
			case o.Kind == manifest.KindDeployment && o.Name == d.Metadata.Name:
				a.problems = append(a.problems, o.Problem("spec.template.spec.volumes", "a persistentVolumeClaim is not allowed with HorizontalPodAutoscaler %s: %s", h.Metadata.Name, manifest.OneWriter))
			}
		}
	}
}

// Scale sets the number of replicas.
func (c *Cluster) Scale(name string, replicas int) error {
	if replicas < 0 || replicas > manifest.MaxReplicas {
		return fmt.Errorf("replicas must be from 0 to %d", manifest.MaxReplicas)
	}
	return c.modifyDeployment(name, func(d *store.Deployment) error {
		if d.Spec.Template.Claim() != "" && replicas != 1 {
			//lint:ignore ST1005 Deployment is the name of the kind
			return fmt.Errorf("Deployment %s has a persistentVolumeClaim, so replicas must be 1: %s", name, manifest.OneWriter)
		}
		setReplicas(d, replicas)
		d.WantedAt = time.Now()
		return nil
	})
}

// Start brings up a Deployment that is at zero, and renews the time it stays
// when it has an idle limit.
func (c *Cluster) Start(name string) error {
	return c.modifyDeployment(name, func(d *store.Deployment) error {
		d.WantedAt = time.Now()
		if d.Replicas() == 0 {
			setReplicas(d, max(1, d.OnDemand))
		}
		return nil
	})
}

func (c *Cluster) modifyDeployment(name string, f func(*store.Deployment) error) error {
	err := c.Store.Update(func(t *store.Tables) (err error) {
		if t.Deployments.Get(name) == nil {
			return ErrNotFound
		}
		t.Deployments.Modify(name, func(d *store.Deployment) { err = f(d) })
		return err
	})
	if err != nil {
		return err
	}
	return c.Store.Flush()
}

// DeletePod removes a pod in an orderly way. Its replica set replaces it.
func (c *Cluster) DeletePod(name string) error {
	err := c.Store.Update(func(t *store.Tables) error {
		if t.Pods.Get(name) == nil {
			return ErrNotFound
		}
		deletePod(t, name, time.Now())
		return nil
	})
	if err != nil {
		return err
	}
	return c.Store.Flush()
}
