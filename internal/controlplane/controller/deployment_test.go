package controller

import (
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/host"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/store"
)

// watch checks a condition after every transaction, not only when all is calm.
func watch(s *store.Store, check func(*store.Tables)) {
	var mu sync.Mutex // controllers commit from different goroutines
	s.Subscribe(func([]store.Change) {
		mu.Lock()
		defer mu.Unlock()
		s.View(check)
	})
}

func versions(pods []*store.Pod) map[string]int {
	out := map[string]int{}
	for _, p := range pods {
		out[p.Template.Container().Env[0].Value]++
	}
	return out
}

func TestDeploymentReachesItsReplicas(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		c.apply(options{replicas: 3}.yaml())
		c.after(time.Second)
		s := c.deployment("web").Status
		if s.ReadyReplicas != 3 || s.AvailableReplicas != 3 || s.UpdatedReplicas != 3 || !s.Rollout.Complete || s.ObservedGeneration != 1 {
			t.Fatalf("status %+v", s)
		}
		if n := len(c.fake.serving("web")); n != 3 {
			t.Errorf("%d endpoints", n)
		}
		if err := c.Scale("web", 1); err != nil {
			t.Fatal(err)
		}
		c.after(time.Second)
		if d := c.deployment("web"); len(c.pods()) != 1 || d.Generation != 2 || d.Status.ObservedGeneration != 2 {
			t.Errorf("%d pods, generation %d, observed %d", len(c.pods()), d.Generation, d.Status.ObservedGeneration)
		}
	})
}

func TestRollingUpdateKeepsTheLimits(t *testing.T) {
	cases := map[string]struct {
		strategy             string
		minAvailable, maxAll int
	}{
		"one more":     {"{type: RollingUpdate, rollingUpdate: {maxSurge: 1, maxUnavailable: 0}}", 4, 5},
		"one less":     {"{type: RollingUpdate, rollingUpdate: {maxSurge: 0, maxUnavailable: 1}}", 3, 4},
		"the defaults": {"{type: RollingUpdate}", 3, 5},
	}
	for name, limits := range cases {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := memoryStore(t)
				var armed atomic.Bool
				least, most := 1000, 0
				watch(s, func(tables *store.Tables) {
					if !armed.Load() {
						return
					}
					available, all := 0, 0
					for _, p := range tables.Pods.List() {
						if !p.Deleting() {
							all++
							if p.Ready {
								available++
							}
						}
					}
					least, most = min(least, available), max(most, all)
				})
				c := start(t, s, newFakeHost(), Config{})
				o := options{replicas: 4, strategy: limits.strategy}
				c.apply(o.yaml())
				c.after(time.Second)
				armed.Store(true)
				o.version = "v2"
				c.apply(o.yaml())
				c.after(20 * time.Second)
				if v := versions(c.pods()); v["v2"] != 4 || len(v) != 1 {
					t.Fatalf("pods by version: %v", v)
				}
				if least != limits.minAvailable || most != limits.maxAll {
					t.Errorf("available went down to %d (want %d), pods up to %d (want %d)", least, limits.minAvailable, most, limits.maxAll)
				}
			})
		})
	}
}

func TestBrokenRevisionKeepsTheOldOneAndRollsBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		c.fake.boot = func(spec host.Spec) {
			if spec.Env["VERSION"] == "bad" {
				time.Sleep(time.Second)
				c.fake.exit(spec.Name, 1, host.Error)
			}
		}
		c.fake.health = func(spec host.Spec, _ string) int {
			if spec.Env["VERSION"] == "bad" {
				return 503
			}
			return 200
		}
		o := options{replicas: 3, extra: "  progressDeadlineSeconds: 60"}
		c.apply(o.yaml())
		c.after(2 * time.Second)
		good := c.deployment("web").Status.Rollout.Hash

		o.version = "bad"
		c.apply(o.yaml())
		c.after(50 * time.Second)
		if v := versions(c.pods()); v["v1"] != 3 || v["bad"] != 1 {
			t.Fatalf("before the deadline: %v", v)
		}
		if n := len(c.fake.serving("web")); n != 3 {
			t.Fatalf("%d endpoints during a broken rollout", n)
		}

		// A pod of the old revision that is deleted comes back in the old one.
		for _, p := range c.pods() {
			if p.Hash == good {
				if err := c.DeletePod(p.Name); err != nil {
					t.Fatal(err)
				}
				break
			}
		}
		c.after(3 * time.Second)
		if v := versions(c.pods()); v["v1"] != 3 || v["bad"] != 1 {
			t.Fatalf("after deleting an old pod: %v", v)
		}

		c.after(10 * time.Second)
		d := c.deployment("web")
		if v := versions(c.pods()); v["v1"] != 3 || v["bad"] != 0 {
			t.Fatalf("after the deadline: %v", v)
		}
		if r := d.Status.Rollout; r.Hash != good || !r.Complete || r.FailedHash == "" || r.Revision != 3 {
			t.Errorf("rollout %+v", r)
		}
		if d.Generation != 3 || d.Status.ObservedGeneration != 3 {
			t.Errorf("a rollback changes the spec: generation %d, observed %d", d.Generation, d.Status.ObservedGeneration)
		}
		if n := c.count("RolledBack"); n != 1 {
			t.Errorf("%d rollbacks", n)
		}
	})
}

// With a dependency down no revision becomes ready, and that is no reason to
// leave the last one that worked.
func TestOutageRollsBackOnlyOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		var outage atomic.Bool
		c.fake.health = func(host.Spec, string) int {
			if outage.Load() {
				return 503
			}
			return 200
		}
		o := options{replicas: 2, extra: "  progressDeadlineSeconds: 60"}
		for _, o.version = range []string{"v1", "v2", "v3"} {
			c.apply(o.yaml())
			c.after(10 * time.Second)
		}
		outage.Store(true)
		o.version = "v4"
		c.apply(o.yaml())
		c.after(10 * time.Minute)
		d := c.deployment("web")
		if v := d.Spec.Template.Container().Env[0].Value; v != "v3" || c.count("RolledBack") != 1 {
			t.Errorf("on %s after %d rollbacks", v, c.count("RolledBack"))
		}
		if r := d.Status.Rollout; !r.Expired || r.RolledBackTo != r.Hash || c.count("ProgressDeadlineExceeded") != 2 {
			t.Errorf("the rollback must be reported too: %+v", r)
		}
		outage.Store(false)
		c.after(10 * time.Second)
		if v := versions(c.pods()); v["v3"] != 2 || len(v) != 1 || !c.deployment("web").Status.Rollout.Complete {
			t.Errorf("after the outage: %v", v)
		}
	})
}

// What a person applies can always be rolled back, also when it worked once and
// also after other rollbacks.
func TestEveryAppliedRevisionCanRollBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		var broken sync.Map
		c.fake.health = func(spec host.Spec, _ string) int {
			if _, bad := broken.Load(spec.Env["VERSION"]); bad {
				return 503
			}
			return 200
		}
		o := options{replicas: 1, strategy: "{type: Recreate}", extra: "  progressDeadlineSeconds: 60"}
		apply := func(version string, wait time.Duration) {
			t.Helper()
			o.version = version
			c.apply(o.yaml())
			c.after(wait)
		}
		apply("v1", 10*time.Second)
		apply("v2", 10*time.Second)
		broken.Store("v1", true)
		apply("v1", 90*time.Second)
		if v := versions(c.pods()); v["v2"] != 1 || c.count("RolledBack") != 1 {
			t.Fatalf("v1 worked before and does not now: %v, %d rollbacks", v, c.count("RolledBack"))
		}
		broken.Store("v3", true)
		apply("v1", 30*time.Second) // replaced before its deadline
		apply("v3", 90*time.Second)
		if v := versions(c.pods()); v["v2"] != 1 || c.count("RolledBack") != 2 {
			t.Errorf("a new revision after the one that failed: %v, %d rollbacks", v, c.count("RolledBack"))
		}
	})
}

func TestAvailableNeedsAPodWithAnyStrategy(t *testing.T) {
	for _, strategy := range []string{"{type: Recreate}", "{type: RollingUpdate, rollingUpdate: {maxSurge: 1, maxUnavailable: 0}}"} {
		synctest.Test(t, func(t *testing.T) {
			c := newCluster(t, Config{})
			var ready atomic.Bool
			c.fake.health = func(host.Spec, string) int {
				if ready.Load() {
					return 200
				}
				return 503
			}
			available := func() store.Condition {
				list := c.deployment("web").Status.Conditions
				return list[slices.IndexFunc(list, func(x store.Condition) bool { return x.Type == store.Available })]
			}
			c.apply(options{replicas: 1, strategy: strategy}.yaml())
			c.after(5 * time.Second)
			if a := available(); a.Status || a.Reason != "MinimumReplicasUnavailable" {
				t.Errorf("%s without a ready pod: %+v", strategy, a)
			}
			ready.Store(true)
			c.after(5 * time.Second)
			if a := available(); !a.Status {
				t.Errorf("%s with a ready pod: %+v", strategy, a)
			}
		})
	}
}

// A pod that becomes ready and dies again and again is not progress.
func TestFlappingRevisionStillMeetsTheDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{RestartBackoff: 2 * time.Second, RestartBackoffMax: 4 * time.Second})
		c.fake.boot = func(spec host.Spec) {
			if spec.Env["VERSION"] == "bad" {
				time.Sleep(3 * time.Second)
				c.fake.exit(spec.Name, 1, host.Error)
			}
		}
		o := options{replicas: 2, extra: "  progressDeadlineSeconds: 30\n  minReadySeconds: 5"}
		c.apply(o.yaml())
		c.after(20 * time.Second)
		o.version = "bad"
		c.apply(o.yaml())
		c.after(40 * time.Second)
		if c.count("RolledBack") != 1 || versions(c.pods())["v1"] != 2 {
			t.Errorf("rollbacks %d, pods %v", c.count("RolledBack"), versions(c.pods()))
		}
	})
}

func TestFirstRevisionHasNowhereToGoBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		var healthy atomic.Bool
		c.fake.health = func(host.Spec, string) int {
			if healthy.Load() {
				return 200
			}
			return 503
		}
		c.apply(options{replicas: 1, extra: "  progressDeadlineSeconds: 10"}.yaml())
		c.after(2 * time.Minute)
		s := c.deployment("web").Status
		i := slices.IndexFunc(s.Conditions, func(x store.Condition) bool { return x.Type == store.Progressing })
		if s.Conditions[i].Status || s.Conditions[i].Reason != "ProgressDeadlineExceeded" || c.count("ProgressDeadlineExceeded") != 1 {
			t.Fatalf("conditions %+v, %d events", s.Conditions, c.count("ProgressDeadlineExceeded"))
		}
		if p := c.onlyPod(); p.Reason != store.ReasonReadinessFailed || p.Message != "HTTP status 503: " {
			t.Errorf("the pod must say why: %q %q", p.Reason, p.Message)
		}
		healthy.Store(true)
		c.after(2 * time.Second)
		if s := c.deployment("web").Status; !s.Rollout.Complete || s.Rollout.Expired {
			t.Errorf("a late success still counts: %+v", s.Rollout)
		}
	})
}

func TestRecreateNeverMixesRevisions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := memoryStore(t)
		mixed := false
		watch(s, func(tables *store.Tables) { mixed = mixed || len(versions(tables.Pods.List())) > 1 })
		h := newFakeHost()
		h.stopTime = time.Second
		c := start(t, s, h, Config{})
		o := options{replicas: 2, strategy: "{type: Recreate}"}
		c.apply(o.yaml())
		c.after(time.Second)
		o.version = "v2"
		c.apply(o.yaml())
		c.after(10 * time.Second)
		if v := versions(c.pods()); v["v2"] != 2 || len(v) != 1 {
			t.Fatalf("pods %v", v)
		}
		if mixed {
			t.Error("pods of two revisions at the same time")
		}
	})
}

func TestHistoryLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		for _, v := range []string{"v1", "v2", "v3", "v4", "v2"} {
			c.apply(options{replicas: 1, version: v, extra: "  revisionHistoryLimit: 2"}.yaml())
			c.after(10 * time.Second)
		}
		var sets []*store.ReplicaSet
		c.Store.View(func(t *store.Tables) { sets = t.ReplicaSets.List() })
		revisions := []int{}
		for _, rs := range sets {
			revisions = append(revisions, rs.Revision)
		}
		slices.Sort(revisions)
		// v2 came back as revision 5 and keeps v3 and v4 behind it.
		if !slices.Equal(revisions, []int{3, 4, 5}) {
			t.Errorf("revisions %v", revisions)
		}
	})
}

func TestDeletedDeploymentTakesItsPods(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		c.apply(options{replicas: 2}.yaml())
		c.after(time.Second)
		if _, err := c.Apply(nil, true); err != nil {
			t.Fatal(err)
		}
		c.after(time.Second)
		running, _ := c.fake.Running(t.Context())
		if len(running) != 0 || len(c.pods()) != 0 || len(c.fake.serving("web")) != 0 {
			t.Errorf("left: %v, %d objects, endpoints %v", running, len(c.pods()), c.fake.serving("web"))
		}
	})
}

func TestScaleToZeroStartsOnRequestAndStopsWhenIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		o := options{replicas: 2, annotations: `{cluster.browser/scale-to-zero: "true", cluster.browser/idle-seconds: "60"}`}
		c.apply(o.yaml())
		c.after(time.Minute)
		if n := len(c.pods()); n != 0 {
			t.Fatalf("%d pods before anybody asked", n)
		}
		if err := c.Start("web"); err != nil {
			t.Fatal(err)
		}
		c.after(40 * time.Second)
		if n := len(c.fake.serving("web")); n != 2 {
			t.Fatalf("%d endpoints after the request", n)
		}
		if err := c.Start("web"); err != nil { // renews the time
			t.Fatal(err)
		}
		c.apply(o.yaml()) // applying the same file must not stop it
		c.after(50 * time.Second)
		if n := len(c.pods()); n != 2 {
			t.Fatalf("%d pods within the idle time", n)
		}
		c.after(15 * time.Second)
		if n := len(c.pods()); n != 0 {
			t.Errorf("%d pods after the idle time", n)
		}
	})
}
