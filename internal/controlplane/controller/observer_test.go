package controller

import (
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/host"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/store"
)

func TestKilledPodRestartsInPlace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		c.apply(options{replicas: 2}.yaml())
		c.after(time.Second)
		victim := c.pods()[0].Name
		c.fake.exit(victim, 137, host.Killed)
		c.after(time.Second)
		if n := len(c.fake.serving("web")); n != 2 {
			t.Errorf("%d endpoints", n)
		}
		p := c.pods()[slices.IndexFunc(c.pods(), func(p *store.Pod) bool { return p.Name == victim })]
		if p.Restarts != 1 || p.LastExit.Reason != host.Killed || p.LastExit.Code != 137 {
			t.Errorf("pod %+v", p)
		}
	})
}

func TestLostExitEventIsFoundByTheResync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{Resync: 30 * time.Second})
		c.apply(options{replicas: 1}.yaml())
		c.after(time.Second)
		name := c.onlyPod().Name
		c.fake.change(func(h *fakeHost) { delete(h.pods, name) }) // no event
		c.after(31 * time.Second)
		if p := c.onlyPod(); p.Name != name || p.Restarts != 1 || p.LastExit.Reason != store.ReasonHostRestarted || !p.Ready {
			t.Errorf("pod %+v", p)
		}
	})
}

func TestNewControlPlaneAdoptsThePods(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		open := func() *store.Store {
			s, err := store.Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			return s
		}
		h := newFakeHost()
		s := open()
		c := start(t, s, h, Config{})
		c.apply(options{replicas: 3}.yaml())
		c.after(time.Second)
		if err := s.Flush(); err != nil {
			t.Fatal(err)
		}
		c.stop()
		before, history := h.pods, len(h.history())
		names := []string{}
		for name := range before {
			names = append(names, name)
		}
		slices.Sort(names)

		// While nobody looks one pod dies, and a stranger appears.
		delete(h.pods, names[0])
		h.pods["stranger"] = host.Spec{Name: "stranger"}
		c = start(t, open(), h, Config{})
		c.after(time.Second)
		if got := h.history()[history:]; !slices.Equal(got, []string{"terminate stranger", "create " + names[0]}) {
			t.Errorf("the other pods must not be touched: %v", got)
		}
		if n := len(h.serving("web")); n != 3 {
			t.Errorf("%d endpoints", n)
		}
		if n := c.count("Adopted"); n != 1 {
			t.Errorf("%d adoptions", n)
		}
	})
}

// A rollout must not fail because the computer was asleep or the tab closed.
func TestDowntimeDoesNotExpireARollout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, h := memoryStore(t), newFakeHost()
		c := start(t, s, h, Config{})
		o := options{replicas: 1, extra: "  progressDeadlineSeconds: 60"}
		c.apply(o.yaml())
		c.after(time.Second)
		began := time.Now()
		h.change(func(h *fakeHost) {
			h.health = func(spec host.Spec, _ string) int {
				if spec.Env["VERSION"] == "v2" && time.Since(began) < 2*time.Hour {
					return 503
				}
				return 200
			}
		})
		o.version = "v2"
		c.apply(o.yaml())
		c.after(time.Second)
		c.stop()
		time.Sleep(2 * time.Hour)
		c = start(t, s, h, Config{})
		c.after(5 * time.Second)
		if v := versions(c.pods()); v["v2"] != 1 || c.count("RolledBack") != 0 {
			t.Errorf("pods %v, events %v", v, c.reasons("Deployment/web"))
		}
	})
}
