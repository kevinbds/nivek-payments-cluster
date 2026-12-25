package controller

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
)

const autoscalerYAML = `
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata: {name: web}
spec:
  scaleTargetRef: {apiVersion: apps/v1, kind: Deployment, name: web}
  minReplicas: 1
  maxReplicas: 6
  metrics:
    - type: External
      external:
        metric: {name: nats_consumer_pending, selector: {matchLabels: {stream: PAYMENTS, consumer: web}}}
        target: {type: AverageValue, averageValue: "10"}
`

func TestDesiredReplicas(t *testing.T) {
	average := manifest.MetricTarget{Type: manifest.TargetAverageValue}
	average.AverageValue, _ = manifest.ParseQuantity("10")
	total := manifest.MetricTarget{Type: manifest.TargetValue}
	total.Value, _ = manifest.ParseQuantity("100")
	for _, c := range []struct {
		target                          manifest.MetricTarget
		pending                         int64
		replicas, running, ready, wants int
	}{
		{average, 0, 3, 3, 3, 0},
		{average, 31, 3, 3, 3, 3}, // 3% over the target is not worth a pod
		{average, 34, 3, 3, 3, 4},
		{average, 100, 1, 1, 0, 10},
		{total, 300, 2, 2, 2, 6},
		{total, 109, 2, 2, 2, 2},
	} {
		if got := desiredReplicas(c.target, c.pending, c.replicas, c.running, c.ready); got != c.wants {
			t.Errorf("%s with %d pending and %d pods: got %d, want %d", c.target.Type, c.pending, c.replicas, got, c.wants)
		}
	}
}

func TestAutoscalerFollowsTheQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		var pending atomic.Int64
		var broken atomic.Bool
		c.Pending = func(_ context.Context, stream, consumer string) (int64, error) {
			if stream != "PAYMENTS" || consumer != "web" {
				t.Errorf("asked for %s/%s", stream, consumer)
			}
			if broken.Load() {
				return 0, errors.New("queue is down")
			}
			return pending.Load(), nil
		}
		yaml := strings.Replace(options{}.yaml(), "  replicas: 0\n", "", 1)
		c.apply(yaml)
		c.apply(autoscalerYAML)
		c.after(time.Second)
		if n := c.deployment("web").Replicas(); n != 1 {
			t.Fatalf("%d replicas with an empty queue", n)
		}
		pending.Store(55)
		c.after(6 * time.Second)
		if n := c.deployment("web").Replicas(); n != 5 { // four more in 15 seconds
			t.Fatalf("%d replicas after the first step", n)
		}
		c.after(15 * time.Second)
		if n := c.deployment("web").Replicas(); n != 6 {
			t.Fatalf("%d replicas, the maximum is 6", n)
		}
		c.apply(yaml) // no replicas in the file: the number of the autoscaler stays
		if n := c.deployment("web").Replicas(); n != 6 {
			t.Fatalf("applying the file changed the replicas to %d", n)
		}

		broken.Store(true)
		c.after(10 * time.Minute)
		if n := c.deployment("web").Replicas(); n != 6 {
			t.Fatalf("%d replicas without a metric", n)
		}
		broken.Store(false)
		pending.Store(0)
		c.after(4 * time.Minute)
		if n := c.deployment("web").Replicas(); n != 6 {
			t.Fatalf("%d replicas inside the window of five minutes", n)
		}
		c.after(2 * time.Minute)
		if n := c.deployment("web").Replicas(); n != 1 {
			t.Fatalf("%d replicas after the window", n)
		}
		if err := c.Scale("web", 0); err != nil {
			t.Fatal(err)
		}
		pending.Store(100)
		c.after(time.Minute)
		if n := c.deployment("web").Replicas(); n != 0 {
			t.Errorf("zero replicas turn the autoscaler off, got %d", n)
		}
	})
}

func TestScalingByHandWinsOverTheAutoscaler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		c.apply(options{replicas: 1}.yaml())
		c.after(time.Second)
		var once sync.Once
		c.Pending = func(context.Context, string, string) (int64, error) {
			once.Do(func() {
				if err := c.Scale("web", 5); err != nil {
					t.Error(err)
				}
			})
			return 60, nil
		}
		c.apply(autoscalerYAML)
		c.after(time.Second)
		if n := c.deployment("web").Replicas(); n != 5 || c.count("SuccessfulRescale") != 0 {
			t.Fatalf("%d replicas, %d rescales by the autoscaler", n, c.count("SuccessfulRescale"))
		}
		// What it did not do must not count against its policies.
		c.after(5 * time.Second)
		if n := c.deployment("web").Replicas(); n != 6 || c.count("SuccessfulRescale") != 1 {
			t.Errorf("%d replicas, %d rescales by the autoscaler", n, c.count("SuccessfulRescale"))
		}
	})
}

func TestScalingRules(t *testing.T) {
	parse := func(behavior string) *manifest.AutoscalerSpec {
		t.Helper()
		objects, err := manifest.Parse([]byte(autoscalerYAML + behavior))
		if err != nil {
			t.Fatal(err)
		}
		return &objects[0].Value.(*manifest.Autoscaler).Spec
	}
	cases := map[string]struct {
		behavior string
		wanted   []int // one reading every ten seconds
		got      []int
	}{
		"window up waits for agreement": {"  behavior: {scaleUp: {stabilizationWindowSeconds: 20}}\n", []int{4, 1, 4, 4, 4, 4}, []int{1, 1, 1, 4, 4, 4}},
		"window down keeps the peak":    {"  behavior: {scaleDown: {stabilizationWindowSeconds: 20}}\n", []int{4, 1, 3, 1, 1, 1}, []int{4, 4, 3, 3, 1, 1}},
		"one pod per half minute":       {"  behavior: {scaleUp: {policies: [{type: Pods, value: 1, periodSeconds: 30}]}}\n", []int{6, 6, 6, 6, 6, 6, 6}, []int{2, 2, 2, 3, 3, 3, 4}},
		"the smaller policy":            {"  behavior: {scaleUp: {selectPolicy: Min, policies: [{type: Pods, value: 3, periodSeconds: 5}, {type: Percent, value: 100, periodSeconds: 5}]}}\n", []int{6, 6, 6}, []int{2, 4, 6}},
		"never down":                    {"  behavior: {scaleDown: {selectPolicy: Disabled, stabilizationWindowSeconds: 0}}\n", []int{3, 1, 1}, []int{3, 3, 3}},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			spec, h, now, current := parse(c.behavior), &history{}, time.Now(), 1
			var got []int
			for _, wanted := range c.wanted {
				if next := h.decide(spec, current, wanted, now); next != current {
					h.changed(now, next-current)
					current = next
				}
				got = append(got, current)
				now = now.Add(10 * time.Second)
			}
			if !slices.Equal(got, c.got) {
				t.Errorf("got %v, want %v", got, c.got)
			}
		})
	}
}
