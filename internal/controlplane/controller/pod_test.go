package controller

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/host"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/store"
)

func TestRestartBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		var stable atomic.Bool
		c.fake.boot = func(spec host.Spec) {
			if !stable.Load() {
				time.Sleep(time.Second)
				c.fake.exit(spec.Name, 1, host.Error)
			}
		}
		c.apply(options{replicas: 1}.yaml())
		c.after(5 * time.Second)
		if p := c.onlyPod(); p.Phase() != store.ReasonCrashLoop || p.Restarts != 2 || p.LastExit.Code != 1 {
			t.Fatalf("phase %s, %d restarts, last exit %+v", p.Phase(), p.Restarts, p.LastExit)
		}
		c.after(20 * time.Minute)
		starts := c.fake.startTimes()
		var waits []time.Duration
		for i := 1; i < len(starts); i++ {
			waits = append(waits, starts[i].Sub(starts[i-1])-time.Second)
		}
		want := []time.Duration{0, 10 * time.Second, 20 * time.Second, 40 * time.Second, 80 * time.Second, 160 * time.Second, 300 * time.Second, 300 * time.Second}
		if len(waits) < len(want) || !slices.Equal(waits[:len(want)], want) {
			t.Fatalf("waits %v, want %v", waits, want)
		}

		// Ten good minutes clear the record: the next restart is immediate.
		stable.Store(true)
		c.after(15 * time.Minute)
		name, before := c.onlyPod().Name, len(c.fake.startTimes())
		c.fake.exit(name, 1, host.Error)
		synctest.Wait()
		if len(c.fake.startTimes()) != before+1 {
			t.Errorf("a container that ran well must restart at once, phase %s", c.onlyPod().Phase())
		}
		if c.onlyPod().Name != name {
			t.Error("a restart keeps the name of the pod")
		}
	})
}

func TestCreateErrorIsShownAndRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		c.fake.change(func(h *fakeHost) { h.createErr = errors.New("image not found") })
		c.apply(options{replicas: 1}.yaml())
		c.after(time.Second)
		p := c.onlyPod()
		if p.LastExit == nil || p.LastExit.Reason != store.ReasonStartError || p.LastExit.Message != "image not found" {
			t.Fatalf("last exit %+v", p.LastExit)
		}
		c.fake.change(func(h *fakeHost) { h.createErr = nil })
		c.after(15 * time.Second)
		if p := c.onlyPod(); p.State != store.PodRunning || !p.Ready {
			t.Errorf("state %s", p.State)
		}
	})
}

func TestDeletedPodDoesNotWaitForItsImage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		c.fake.change(func(h *fakeHost) { h.pulling = true })
		c.apply(options{replicas: 2}.yaml())
		c.after(time.Second)
		old := c.pods()[0]
		if old.State != store.PodCreating {
			t.Fatalf("state %s", old.State)
		}
		if err := c.Scale("web", 0); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if n := len(c.pods()); n != 0 {
			t.Errorf("%d pods hold their memory until their image arrives", n)
		}
		// A worker may hold the pod as it was just before it was deleted.
		c.fake.change(func(h *fakeHost) { h.pulling = false })
		if err := c.start(t.Context(), old); err != nil || len(c.fake.history()) != 0 {
			t.Errorf("a deleted pod must not start: %v, %v", c.fake.history(), err)
		}
	})
}

func TestMissingConfigMap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		yaml := strings.Replace(options{replicas: 1}.yaml(), "resources:", "envFrom: [{configMapRef: {name: shared}}]\n          resources:", 1)
		c.apply(yaml)
		c.after(time.Minute)
		if p := c.onlyPod(); p.Phase() != store.ReasonConfigError || p.Message != `configmap "shared" not found` || p.Restarts != 0 {
			t.Fatalf("phase %s, message %q, %d restarts", p.Phase(), p.Message, p.Restarts)
		}
		c.apply("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: shared}\ndata: {LEVEL: debug}\n")
		c.after(time.Second)
		p := c.onlyPod()
		if !p.Ready || c.fake.pods[p.Name].Env["LEVEL"] != "debug" {
			t.Errorf("phase %s, env %v", p.Phase(), c.fake.pods[p.Name].Env)
		}
	})
}

func TestDeletedPodLeavesItsServiceBeforeItEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newFakeHost()
		h.stopTime = 2 * time.Second
		c := start(t, memoryStore(t), h, Config{})
		c.apply(options{replicas: 1}.yaml())
		c.after(time.Second)
		name := c.onlyPod().Name
		if err := c.DeletePod(name); err != nil {
			t.Fatal(err)
		}
		c.after(time.Second)
		if slices.Contains(h.serving("web"), name) {
			t.Error("still in the service")
		}
		if running, _ := h.Running(t.Context()); !slices.Contains(running, name) || len(running) != 2 {
			t.Errorf("while it stops: %v", running)
		}
		c.after(2 * time.Second)
		if running, _ := h.Running(t.Context()); slices.Contains(running, name) || len(running) != 1 {
			t.Errorf("after it stopped: %v", running)
		}
		for _, line := range h.history() {
			if strings.Contains(line, "while in") {
				t.Error(line)
			}
		}
		if err := c.DeletePod("nobody"); !errors.Is(err, ErrNotFound) {
			t.Errorf("got %v", err)
		}
	})
}

// While the host cannot take a pod out of its services, the pod must live.
func TestPodWaitsForTheHostToChangeTheEndpoints(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		c.apply(options{replicas: 1}.yaml())
		c.after(time.Second)
		name := c.onlyPod().Name
		c.fake.change(func(h *fakeHost) { h.routeErr = errors.New("busy") })
		if err := c.DeletePod(name); err != nil {
			t.Fatal(err)
		}
		c.after(time.Minute)
		if running, _ := c.fake.Running(t.Context()); !slices.Contains(running, name) {
			t.Error("the pod ended while its service still sent requests to it")
		}
		c.fake.change(func(h *fakeHost) { h.routeErr = nil })
		c.after(2 * time.Minute)
		if running, _ := c.fake.Running(t.Context()); slices.Contains(running, name) || len(running) != 1 {
			t.Errorf("running %v", running)
		}
	})
}

// The answer to a probe can arrive after the container it was sent to ended.
func TestLateProbeAnswerIsForTheOldContainer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		c.fake.health = func(host.Spec, string) int { return 503 }
		c.apply(options{replicas: 1}.yaml())
		c.after(time.Second)
		old := c.onlyPod()
		c.fake.exit(old.Name, 1, host.Error)
		c.after(time.Second)
		if now := c.onlyPod(); now.Starts != old.Starts+1 || now.State != store.PodRunning {
			t.Fatalf("the pod did not restart: %+v", now)
		}
		if c.setHealth(t.Context(), old, func(p *store.Pod, _ say) { p.Ready = true }) || c.onlyPod().Ready {
			t.Error("the new container is not ready because the old one was")
		}
	})
}

// Both probes of a container can answer at the same moment.
func TestPodThatFailedItsLivenessIsNotReadyAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		c.fake.stopTime = 10 * time.Second
		c.apply(options{replicas: 1}.yaml())
		c.after(time.Second)
		p := c.onlyPod()
		c.fail(t.Context(), p, store.ReasonLivenessFailed, "Liveness probe failed: timeout")
		if c.setHealth(t.Context(), p, func(p *store.Pod, _ say) { p.Ready = true }) || c.onlyPod().Ready {
			t.Error("ready while it is being stopped")
		}
	})
}

func TestReadinessControlsTheEndpoints(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		var ready atomic.Bool
		c.fake.health = func(host.Spec, string) int {
			if ready.Load() {
				return 200
			}
			return 503
		}
		c.apply(options{replicas: 1, probes: "readinessProbe: {httpGet: {path: /readyz, port: 8080}, periodSeconds: 1, failureThreshold: 3}"}.yaml())
		c.after(10 * time.Second)
		if n := len(c.fake.serving("web")); n != 0 {
			t.Fatalf("%d endpoints before the pod is ready", n)
		}
		ready.Store(true)
		c.after(time.Second)
		if n := len(c.fake.serving("web")); n != 1 {
			t.Fatalf("%d endpoints", n)
		}
		ready.Store(false)
		c.after(1500 * time.Millisecond)
		if n := len(c.fake.serving("web")); n != 1 {
			t.Error("one or two failures are below the threshold")
		}
		c.after(2 * time.Second)
		if n := len(c.fake.serving("web")); n != 0 {
			t.Error("a pod that is not ready must leave the service")
		}
		if p := c.onlyPod(); p.Restarts != 0 {
			t.Error("readiness never restarts a pod")
		}
	})
}

func TestLivenessRestartsAndStartupProtects(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		began := time.Now()
		var stuck atomic.Bool
		c.fake.health = func(_ host.Spec, path string) int {
			if time.Since(began) < 20*time.Second || (path == "/healthz" && stuck.Load()) {
				return 500
			}
			return 200
		}
		c.apply(options{replicas: 1, probes: `startupProbe: {httpGet: {path: /healthz, port: 8080}, periodSeconds: 5, failureThreshold: 10}
          livenessProbe: {httpGet: {path: /healthz, port: 8080}, periodSeconds: 2, failureThreshold: 2}`}.yaml())
		c.after(15 * time.Second)
		if p := c.onlyPod(); p.Started || p.Ready || p.Restarts != 0 {
			t.Fatalf("while it boots: %+v", p)
		}
		c.after(10 * time.Second)
		if p := c.onlyPod(); !p.Started || !p.Ready {
			t.Fatal("without a readiness probe it is ready once it started")
		}
		stuck.Store(true)
		c.after(5 * time.Second)
		p := c.onlyPod()
		if p.Restarts != 1 || !strings.HasPrefix(p.LastExit.Message, "Liveness probe failed: HTTP status 500") {
			t.Errorf("%d restarts, last exit %+v", p.Restarts, p.LastExit)
		}
	})
}

func TestStartupProbeGivesUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		c.fake.health = func(host.Spec, string) int { return 500 }
		c.apply(options{replicas: 1, probes: "startupProbe: {tcpSocket: {port: 9}, periodSeconds: 1, failureThreshold: 3}\n          readinessProbe: {httpGet: {port: 8080}}"}.yaml())
		c.after(time.Second)
		if p := c.onlyPod(); !p.Started || p.Ready {
			t.Fatalf("a TCP probe only needs a connection: %+v", p)
		}
		c.apply(options{replicas: 1, version: "v2", probes: "startupProbe: {httpGet: {port: 8080}, periodSeconds: 1, failureThreshold: 3}"}.yaml())
		c.after(3 * time.Second)
		restarts := 0
		for _, p := range c.pods() {
			restarts += p.Restarts
		}
		if restarts != 1 {
			t.Errorf("%d restarts", restarts)
		}
	})
}

func TestMemoryBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := memoryStore(t)
		most := int64(0)
		watch(s, func(tables *store.Tables) { most = max(most, MemoryInUse(tables)[store.LocalNode]) })
		c := start(t, s, newFakeHost(), Config{MemoryBudget: 160 << 20})
		c.apply(options{name: "small", replicas: 2, memory: "32Mi"}.yaml())
		c.apply(options{name: "large", replicas: 2, memory: "64Mi"}.yaml())
		c.after(time.Second)
		var pending *store.Pod
		for _, p := range c.pods() {
			if !p.Scheduled {
				if pending != nil {
					t.Fatal("only one pod does not fit")
				}
				pending = p
			}
		}
		if pending == nil || pending.Phase() != store.ReasonPending || pending.Message != "Insufficient memory: needs 64Mi, 32Mi of 160Mi are free" {
			t.Fatalf("pending pod %+v", pending)
		}
		if err := c.Scale("small", 0); err != nil {
			t.Fatal(err)
		}
		c.after(time.Second)
		if d := c.deployment("large"); d.Status.ReadyReplicas != 2 {
			t.Errorf("freed memory must be used: %+v", d.Status)
		}
		c.apply(options{name: "huge", replicas: 1, memory: "1Gi"}.yaml())
		c.after(time.Second)
		for _, p := range c.pods() {
			if p.Deployment == "huge" && !strings.Contains(p.Message, "more than the 160Mi of the whole cluster") {
				t.Errorf("message %q", p.Message)
			}
		}
		if most > 160<<20 {
			t.Errorf("the budget was exceeded: %s", manifest.FormatMemory(most))
		}
	})
}

func TestVolumeHasOnePodAtATime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newFakeHost()
		h.stopTime = 5 * time.Second
		c := start(t, memoryStore(t), h, Config{})
		o := options{replicas: 1, volume: "data", strategy: "{type: Recreate}"}
		c.apply(o.yaml())
		c.after(time.Second)
		if p := c.onlyPod(); p.Message != `persistentvolumeclaim "data" not found` {
			t.Fatalf("message %q", p.Message)
		}
		c.apply("apiVersion: v1\nkind: PersistentVolumeClaim\nmetadata: {name: data}\nspec: {accessModes: [ReadWriteOnce], resources: {requests: {storage: 1Gi}}}\n")
		c.after(time.Second)
		old := c.onlyPod()
		if v := h.pods[old.Name].Volume; v == nil || v.Name != "data" || v.Path != "/data" {
			t.Fatalf("volume %+v", v)
		}
		o.version = "v2"
		c.apply(o.yaml())
		c.after(2 * time.Second)
		for _, p := range c.pods() {
			if p.Name != old.Name && (p.Scheduled || p.Message != `volume "data" is in use by pod `+old.Name) {
				t.Errorf("new pod while the old one drains: %+v", p)
			}
		}
		c.after(5 * time.Second)
		if p := c.onlyPod(); !p.Ready || p.Name == old.Name {
			t.Errorf("after the old pod ended: %+v", p)
		}
	})
}

const claimYAML = "apiVersion: v1\nkind: PersistentVolumeClaim\nmetadata: {name: data}\nspec: {accessModes: [ReadWriteOnce], resources: {requests: {storage: 1Gi}}}\n---"

// A Deployment gets a volume while it has three replicas, once from a file that
// leaves the number out and once from a rollback.
func TestNewVolumeLeavesOnePod(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		c.apply(options{replicas: 3}.yaml())
		c.after(time.Second)
		with := options{version: "v2", volume: "data", strategy: "{type: Recreate}"}
		c.apply(claimYAML + strings.Replace(with.yaml(), "  replicas: 0\n", "", 1))
		c.after(10 * time.Second)
		if d := c.deployment("web"); d.Replicas() != 1 || !c.onlyPod().Ready || !d.Status.Rollout.Complete {
			t.Errorf("%d replicas, rollout %+v", d.Replicas(), d.Status.Rollout)
		}
	})
	for _, replicas := range []int{1, 3} {
		synctest.Test(t, func(t *testing.T) {
			c := newCluster(t, Config{})
			c.fake.health = func(spec host.Spec, _ string) int {
				if spec.Env["VERSION"] == "bad" {
					return 503
				}
				return 200
			}
			// The queue answers after the rollback, to a question from before it.
			c.Pending = func(context.Context, string, string) (int64, error) {
				for c.deployment("web").Spec.Template.Claim() == "" {
					time.Sleep(time.Second)
				}
				return 1000, nil
			}
			const deadline = "  progressDeadlineSeconds: 60"
			c.apply(claimYAML + options{replicas: 1, volume: "data", strategy: "{type: Recreate}", extra: deadline}.yaml())
			c.after(10 * time.Second)
			c.apply(options{version: "bad", replicas: replicas, extra: deadline}.yaml())
			c.apply(autoscalerYAML)
			c.after(3 * time.Minute)
			d := c.deployment("web")
			if d.Spec.Template.Claim() != "data" || d.Spec.Strategy.Type != manifest.Recreate || d.Replicas() != 1 || !d.Status.Rollout.Complete {
				t.Errorf("claim %q, strategy %+v, %d replicas, rollout %+v", d.Spec.Template.Claim(), d.Spec.Strategy, d.Replicas(), d.Status.Rollout)
			}
			if p := c.onlyPod(); !p.Ready || p.Template.Claim() != "data" {
				t.Errorf("pod %+v", p)
			}
		})
	}
}

// The rules about files are in package manifest; these are about the objects
// that are already in the cluster.
func TestVolumeHasOneWriter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		const autoscaler = `
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata: {name: store}
spec:
  scaleTargetRef: {apiVersion: apps/v1, kind: Deployment, name: store}
  maxReplicas: 2
  metrics: [{type: External, external: {metric: {name: nats_consumer_pending, selector: {matchLabels: {stream: S, consumer: c}}}, target: {type: AverageValue, averageValue: "1"}}}]
`
		with := options{name: "store", replicas: 1, volume: "data", strategy: "{type: Recreate}"}
		without := with
		without.volume = ""
		refused := func(yaml, object, path string) {
			t.Helper()
			objects, err := manifest.Parse([]byte(yaml))
			if err != nil {
				t.Fatal(err)
			}
			_, err = c.Apply(objects, false)
			var problems manifest.Problems
			if !errors.As(err, &problems) || problems[0].Object != object || problems[0].Path != path || !strings.Contains(problems[0].Message, manifest.OneWriter) {
				t.Errorf("got %v", err)
			}
		}
		c.apply(claimYAML + with.yaml())
		refused(autoscaler, "HorizontalPodAutoscaler/store", "spec.scaleTargetRef.name")
		for _, n := range []int{0, 2} {
			if err := c.Scale("store", n); err == nil || !strings.Contains(err.Error(), manifest.OneWriter) {
				t.Errorf("scale to %d: %v", n, err)
			}
		}
		if err := c.Scale("store", 1); err != nil {
			t.Error(err)
		}
		c.apply(without.yaml())
		c.apply(autoscaler)
		refused(with.yaml(), "Deployment/store", "spec.template.spec.volumes")
		c.after(time.Second)
		if n := c.deployment("store").Replicas(); n != 1 {
			t.Errorf("%d replicas", n)
		}
	})
}

func TestExpand(t *testing.T) {
	env := map[string]string{"HOST": "nats", "EMPTY": ""}
	for in, want := range map[string]string{
		"nats://$(HOST):4222": "nats://nats:4222", "$(EMPTY)x": "x", "$(MISSING)": "$(MISSING)", "$$(HOST)": "$(HOST)", "a$b": "a$b", "$": "$", "$(HOST": "$(HOST",
	} {
		if got := expand(in, env); got != want {
			t.Errorf("%q: got %q, want %q", in, got, want)
		}
	}
}
