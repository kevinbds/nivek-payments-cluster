package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/journal"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/store"
	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
)

// tolerance is the change of the metric that is not worth a new pod. It is the
// default of the Kubernetes controller.
const tolerance = 0.1

func (c *Cluster) autoscalerLoop() *loop {
	l := newLoop("autoscaler", 1)
	l.all = func(t *store.Tables) []string { return names(t.Autoscalers.List(), autoscalerName) }
	l.affected = func(ch store.Change) []string {
		// Its own status must not wake it: the pace is AutoscalerPeriod.
		old, _ := ch.Old.(*store.Autoscaler)
		now, _ := ch.New.(*store.Autoscaler)
		if now == nil || (old != nil && reflect.DeepEqual(old.Spec, now.Spec)) {
			return nil
		}
		return []string{now.Metadata.Name}
	}
	l.reconcile = c.autoscale
	return l
}

// scalingHistory is what the stabilization windows and the policies look back
// at. It is only in memory: after a restart the windows start again from the
// current number of replicas, as in Kubernetes.
type scalingHistory map[string]*history

type history struct {
	recommended []sample // what each reading asked for
	changes     []sample // pods added (positive) or removed (negative)
}

type sample struct {
	at    time.Time
	value int
}

// changed records pods that were really added or removed.
func (h *history) changed(at time.Time, pods int) { h.changes = append(h.changes, sample{at, pods}) }

// since adds up the values inside a window.
func since(list []sample, from time.Time) (added, removed int) {
	for _, s := range list {
		if s.at.After(from) {
			added, removed = added+max(s.value, 0), removed+max(-s.value, 0)
		}
	}
	return added, removed
}

func forget(list []sample, before time.Time) []sample {
	for len(list) > 0 && list[0].at.Before(before) {
		list = list[1:]
	}
	return list
}

func (c *Cluster) autoscale(ctx context.Context, name string) (time.Duration, error) {
	var a *store.Autoscaler
	var d *store.Deployment
	c.Store.View(func(t *store.Tables) {
		if a = t.Autoscalers.Get(name); a != nil {
			d = t.Deployments.Get(a.Spec.ScaleTargetRef.Name)
		}
	})
	if a == nil {
		delete(c.scaling, name) // the loop has a single worker
		return 0, nil
	}
	status := a.Status
	active := store.Condition{Type: store.ScalingActive, Status: true, Reason: "ValidMetricFound", Since: time.Now()}
	switch {
	case d == nil:
		active.Status, active.Reason, active.Message = false, "FailedGetScale", "deployment "+a.Spec.ScaleTargetRef.Name+" not found"
	case d.Replicas() == 0:
		active.Status, active.Reason, active.Message = false, "ScalingDisabled", "the deployment is at zero replicas"
	case d.Spec.Template.Claim() != "":
		// Apply refuses this, but a rollback can bring the volume back.
		active.Status, active.Reason, active.Message = false, "ScalingDisabled", "the deployment has a persistentVolumeClaim: "+manifest.OneWriter
	default:
		labels := a.Spec.Metrics[0].External.Metric.Selector.MatchLabels
		limited, cancel := context.WithTimeout(ctx, c.Config.AutoscalerPeriod)
		pending, err := c.Pending(limited, labels["stream"], labels["consumer"])
		cancel()
		if ctx.Err() != nil {
			return 0, nil
		}
		if err != nil {
			// Without the metric nothing moves: guessing could remove the pods
			// that are working on the backlog.
			active.Status, active.Reason, active.Message = false, "FailedGetExternalMetric", err.Error()
			break
		}
		status.Metric = pending
		wanted := desiredReplicas(a.Spec.Metrics[0].External.Target, pending, d.Replicas(), d.Status.Replicas, d.Status.ReadyReplicas)
		if c.scaling[name] == nil {
			c.scaling[name] = &history{}
		}
		status.CurrentReplicas = d.Replicas()
		status.DesiredReplicas = c.scaling[name].decide(&a.Spec, d.Replicas(), wanted, time.Now())
	}
	status.Conditions = store.SetCondition(status.Conditions, active)
	return c.Config.AutoscalerPeriod, c.update(func(t *store.Tables, say say) error {
		old := t.Autoscalers.Get(name)
		if old == nil {
			return nil
		}
		if !active.Status && (len(old.Status.Conditions) == 0 || old.Status.Conditions[0].Reason != active.Reason) {
			say(journal.Warning, active.Reason, "HorizontalPodAutoscaler/"+name, "%s", active.Message)
		}
		if active.Status && status.DesiredReplicas != status.CurrentReplicas {
			t.Deployments.Modify(d.Metadata.Name, func(now *store.Deployment) {
				if now.Replicas() != status.CurrentReplicas || now.Spec.Template.Claim() != "" {
					return // somebody else changed it meanwhile, decide again later
				}
				setReplicas(now, status.DesiredReplicas)
				status.LastScaleAt = time.Now()
				c.scaling[name].changed(status.LastScaleAt, status.DesiredReplicas-status.CurrentReplicas)
				say(journal.Normal, "SuccessfulRescale", "HorizontalPodAutoscaler/"+name, "From %d to %d replicas, %d messages pending",
					status.CurrentReplicas, status.DesiredReplicas, status.Metric)
			})
		}
		t.Autoscalers.Modify(name, func(a *store.Autoscaler) { a.Status = status })
		return nil
	})
}

// desiredReplicas is the formula of the Kubernetes controller for an external
// metric, before any limit.
func desiredReplicas(target manifest.MetricTarget, pending int64, replicas, running, ready int) int {
	usage := float64(pending) * 1000 // targets are in thousandths
	if target.Type == manifest.TargetAverageValue {
		per := float64(target.AverageValue.Milli())
		if ratio := usage / (per * float64(running)); running > 0 && math.Abs(ratio-1) <= tolerance {
			return running
		}
		return int(math.Ceil(usage / per))
	}
	ratio := usage / float64(target.Value.Milli())
	if math.Abs(ratio-1) <= tolerance {
		return replicas
	}
	return int(math.Ceil(ratio * float64(ready)))
}

// decide applies the stabilization windows, the policies and the limits of the
// autoscaler to what the metric asks for.
func (h *history) decide(spec *manifest.AutoscalerSpec, current, wanted int, now time.Time) int {
	up, down := spec.Behavior.ScaleUp, spec.Behavior.ScaleDown
	upWindow := time.Duration(*up.StabilizationWindowSeconds) * time.Second
	downWindow := time.Duration(*down.StabilizationWindowSeconds) * time.Second
	h.recommended = forget(h.recommended, now.Add(-max(upWindow, downWindow)))
	if len(h.recommended) == 0 {
		// The first reading, also after a long time without a metric.
		h.recommended = []sample{{now, current}}
	}
	h.recommended = append(h.recommended, sample{now, wanted})

	// A move needs the agreement of every reading in the window of its
	// direction: the lowest one when growing, the highest one when shrinking.
	lowest, highest := wanted, wanted
	for _, r := range h.recommended {
		if r.at.After(now.Add(-upWindow)) {
			lowest = min(lowest, r.value)
		}
		if r.at.After(now.Add(-downWindow)) {
			highest = max(highest, r.value)
		}
	}
	result := min(max(current, lowest), highest)

	h.changes = forget(h.changes, now.Add(-30*time.Minute)) // the longest period a policy may have
	switch {
	case result > current:
		result = min(result, h.limit(up, current, now, 1))
	case result < current:
		result = max(result, h.limit(down, current, now, -1))
	}
	return min(max(result, *spec.MinReplicas), spec.MaxReplicas)
}

// limit is how far the policies allow to go in a direction (1 up, -1 down).
// Each policy counts from the number of pods at the start of its period.
func (h *history) limit(r *manifest.ScalingRules, current int, now time.Time, direction int) int {
	if r.SelectPolicy == manifest.SelectDisabled {
		return current
	}
	best := 0
	for i, p := range r.Policies {
		added, removed := since(h.changes, now.Add(-time.Duration(p.PeriodSeconds)*time.Second))
		start := current - added + removed
		var to int
		switch {
		case p.Type == manifest.PolicyPods:
			to = start + direction*p.Value
		case direction > 0:
			to = int(math.Ceil(float64(start) * (1 + float64(p.Value)/100)))
		default:
			to = int(float64(start) * (1 - float64(p.Value)/100))
		}
		farther := (to-best)*direction > 0
		if i == 0 || farther == (r.SelectPolicy == manifest.SelectMax) {
			best = to
		}
	}
	if (best-current)*direction < 0 {
		return current // the period already used up its changes
	}
	return best
}

// brokerPending reads the monitoring endpoint of the queue. Messages that were
// delivered and not acknowledged count too: they are still work.
func brokerPending(client *http.Client) func(context.Context, string, string) (int64, error) {
	base := strings.TrimSuffix(platform.Env("NATS_MONITOR_URL", "http://nats:8080"), "/")
	return func(ctx context.Context, stream, consumer string) (int64, error) {
		q := url.Values{"acc": {"$G"}, "streams": {"true"}, "consumers": {"true"}}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/jsz?"+q.Encode(), nil)
		if err != nil {
			return 0, err
		}
		res, err := client.Do(req)
		if err != nil {
			return 0, err
		}
		defer func() { _ = res.Body.Close() }()
		if res.StatusCode != http.StatusOK {
			return 0, fmt.Errorf("the queue answered %s", res.Status)
		}
		var info struct {
			Accounts []struct {
				Streams []struct {
					Name      string `json:"name"`
					Consumers []struct {
						Name       string `json:"name"`
						Pending    int64  `json:"num_pending"`
						AckPending int64  `json:"num_ack_pending"`
					} `json:"consumer_detail"`
				} `json:"stream_detail"`
			} `json:"account_details"`
		}
		if err := json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(&info); err != nil {
			return 0, err
		}
		for _, a := range info.Accounts {
			for _, s := range a.Streams {
				if s.Name != stream {
					continue
				}
				for _, c := range s.Consumers {
					if c.Name == consumer {
						return c.Pending + c.AckPending, nil
					}
				}
			}
		}
		return 0, fmt.Errorf("stream %s has no consumer %s yet", stream, consumer)
	}
}
