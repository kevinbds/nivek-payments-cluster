package controller

import (
	"context"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/host"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/store"
)

// device is another device that joined, from the side of the control plane.
type device struct {
	c      *cluster
	name   string
	joined time.Time
	quiet  context.CancelFunc
}

// join registers a device that says that it is there once a second.
func (c *cluster) join(name string, memoryMiB int64) *device {
	synctest.Wait() // until the cluster watches its host
	d := &device{c: c, name: name, joined: time.Now()}
	d.announce(memoryMiB)
	d.speak()
	synctest.Wait()
	return d
}

func (d *device) announce(memoryMiB int64) {
	d.c.fake.tell(host.Event{Node: d.name, Type: host.NodeJoined, At: d.joined.UnixMilli(), MemoryMiB: memoryMiB, Labels: map[string]string{"kind": "phone"}})
}

func (d *device) speak() {
	ctx, cancel := context.WithCancel(d.c.t.Context())
	d.quiet = cancel
	d.c.t.Cleanup(cancel)
	go func() {
		tick := time.NewTicker(heartbeat)
		defer tick.Stop()
		for {
			d.c.fake.tell(host.Event{Node: d.name, Type: host.NodeAlive, At: time.Now().UnixMilli()})
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
	}()
}

// leave ends the channel of the device, as the kernel reports it.
func (d *device) leave() {
	d.quiet()
	d.c.fake.tell(host.Event{Node: d.name, Type: host.NodeLeft, At: time.Now().UnixMilli(), Reason: "it left"})
	for _, p := range d.c.pods() {
		if p.Node == d.name {
			d.c.fake.exit(p.Name, 137, "NodeLost")
		}
	}
	synctest.Wait()
}

func (c *cluster) node(name string) *store.Node {
	c.t.Helper()
	var n *store.Node
	c.Store.View(func(t *store.Tables) { n = t.Nodes.Get(name) })
	if n == nil {
		c.t.Fatalf("no node %s", name)
	}
	return n
}

const (
	tolerates = "tolerations: [{key: cluster.browser/guest, operator: Exists, effect: NoSchedule}, " +
		"{key: node.kubernetes.io/unreachable, operator: Exists, effect: NoExecute, tolerationSeconds: 2}]"
	prefers = "affinity: {nodeAffinity: {preferredDuringSchedulingIgnoredDuringExecution: " +
		"[{weight: 100, preference: {matchExpressions: [{key: kind, operator: In, values: [phone]}]}}]}}"
)

// placed adds fields to the pod of a manifest.
func placed(o options, fields ...string) string {
	yaml := o.yaml()
	for _, f := range fields {
		yaml = strings.Replace(yaml, "      containers:\n", "      "+f+"\n      containers:\n", 1)
	}
	return yaml
}

func TestPodGoesToTheNodeItPrefers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		c.join("phone", 128)
		c.apply(placed(options{name: "there", replicas: 1}, tolerates, prefers))
		c.apply(placed(options{name: "here", replicas: 1}, tolerates))
		c.apply(placed(options{name: "stranger", replicas: 1}, prefers))
		c.after(2 * time.Second)
		want := map[string]string{"there": "phone", "here": store.LocalNode, "stranger": store.LocalNode}
		for _, p := range c.pods() {
			if p.NodeName() != want[p.Deployment] || !p.Ready {
				t.Errorf("%s is on %q, ready %v, want it on %s", p.Name, p.NodeName(), p.Ready, want[p.Deployment])
			}
			if spec := c.fake.pods[p.Name]; spec.Node != p.Node {
				t.Errorf("the host was told %q about %s", spec.Node, p.Name)
			}
		}
	})
}

func TestNodeWithoutRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		c.join("phone", 128)
		// A preference goes elsewhere, and a selector waits.
		c.apply(placed(options{name: "flexible", replicas: 3}, tolerates, prefers))
		on := map[string]int{}
		for _, p := range c.pods() {
			on[p.NodeName()]++
		}
		if on["phone"] != 2 || on[store.LocalNode] != 1 {
			t.Errorf("got %v, want two pods on the phone and one here", on)
		}
		c.apply(placed(options{name: "strict", replicas: 1}, tolerates, "nodeSelector: {kubernetes.io/hostname: phone}"))
		for _, p := range c.pods() {
			if p.Deployment == "strict" && (p.Scheduled || p.Message != "0/2 nodes are available: 1 Insufficient memory: needs 64Mi, 0Mi of 128Mi are free; 1 didn't match the node selector of the pod") {
				t.Errorf("scheduled %v: %s", p.Scheduled, p.Message)
			}
		}
	})
}

func TestVolumeStaysHere(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		c.join("phone", 128)
		c.apply("apiVersion: v1\nkind: PersistentVolumeClaim\nmetadata: {name: data}\nspec: {accessModes: [ReadWriteOnce], resources: {requests: {storage: 1Gi}}}\n---\n" +
			placed(options{name: "db", replicas: 1, volume: "data", strategy: "{type: Recreate}"}, tolerates, prefers))
		if p := c.onlyPod(); p.NodeName() != store.LocalNode {
			t.Errorf("a pod with a volume is on %q", p.NodeName())
		}
	})
}

// The whole point: a device that leaves costs its pods, never the service.
func TestNodeLeaves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{})
		phone := c.join("phone", 128)
		c.apply(placed(options{replicas: 1}, tolerates, prefers))
		c.after(2 * time.Second)
		lost := c.onlyPod()
		if got := c.fake.serving("web"); !slices.Equal(got, []string{lost.Name}) {
			t.Fatalf("serving %v", got)
		}
		phone.leave()
		p := c.onlyPod()
		if p.Name == lost.Name || p.NodeName() != store.LocalNode || p.State != store.PodRunning || p.Restarts != 0 {
			t.Errorf("got pod %s on %q, %s, %d restarts, want a new one that runs here at once", p.Name, p.NodeName(), p.State, p.Restarts)
		}
		if got := c.reasons("Node/phone"); !slices.Equal(got, []string{"RegisteredNode", "RemovingNode"}) {
			t.Errorf("events %v", got)
		}
		c.after(time.Second)
		if got := c.fake.serving("web"); !slices.Equal(got, []string{p.Name}) {
			t.Errorf("serving %v", got)
		}
		if c.count("BackOff")+c.count("Exited") != 0 {
			t.Error("a lost node counted as a crash of the program")
		}
	})
}

func TestNodeGoesSilent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{NodeMonitorGracePeriod: 3 * time.Second})
		phone := c.join("phone", 128)
		c.apply(placed(options{replicas: 1, probes: "livenessProbe: {httpGet: {path: /healthz, port: 8080}, periodSeconds: 1, failureThreshold: 3}"}, tolerates, prefers))
		c.after(10 * time.Second)
		lost := c.onlyPod()
		if n := c.node("phone"); !n.Ready || !lost.Ready {
			t.Fatalf("node ready %v, pod ready %v", n.Ready, lost.Ready)
		}
		phone.quiet()
		c.fake.change(func(h *fakeHost) {
			h.health = func(s host.Spec, _ string) int { return map[bool]int{true: 503, false: 200}[s.Node != ""] }
		})

		c.after(3100 * time.Millisecond)
		p := c.onlyPod()
		if n := c.node("phone"); n.Ready || len(n.Taints) != 3 {
			t.Errorf("after the grace period the node is ready %v with taints %v", n.Ready, n.Taints)
		}
		if p.Name != lost.Name || p.Serving() || p.Deleting() || len(c.fake.serving("web")) != 0 {
			t.Errorf("a pod on a silent node takes work: serving %v, deleting %v, endpoints %v", p.Serving(), p.Deleting(), c.fake.serving("web"))
		}
		// Nobody asked the pod, so nobody says that it is ill.
		if c.count("Unhealthy") != 0 {
			t.Error("probes that could not arrive counted against the pod")
		}

		c.after(2 * time.Second)
		p = c.onlyPod()
		if p.Name == lost.Name || p.NodeName() != store.LocalNode || !p.Ready || p.Restarts != 0 {
			t.Errorf("after the toleration: pod %s on %q, ready %v", p.Name, p.NodeName(), p.Ready)
		}
		if !slices.Contains(c.reasons("Pod/"+lost.Name), "TaintManagerEviction") {
			t.Errorf("events %v", c.reasons("Pod/"+lost.Name))
		}
	})
}

func TestNodeComesBackInTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCluster(t, Config{NodeMonitorGracePeriod: 3 * time.Second, UnreachableToleration: time.Minute})
		phone := c.join("phone", 128)
		// Without tolerationSeconds of its own, the pod waits for the default.
		c.apply(placed(options{replicas: 1}, "tolerations: [{key: cluster.browser/guest, operator: Exists}]", prefers))
		c.after(2 * time.Second)
		before := c.onlyPod()
		phone.quiet()
		c.after(30 * time.Second)
		if c.node("phone").Ready || len(c.fake.serving("web")) != 0 {
			t.Error("still ready after 30 s of silence")
		}
		// Asking the host again proves nothing about the device.
		phone.announce(128)
		synctest.Wait()
		if c.node("phone").Ready {
			t.Error("a repeated event counted as a sign of life")
		}
		phone.speak()
		synctest.Wait()
		if p := c.onlyPod(); p.Name != before.Name || !p.Serving() || !c.node("phone").Ready || !slices.Equal(c.fake.serving("web"), []string{p.Name}) {
			t.Errorf("the pod %s is now %s, serving %v, endpoints %v", before.Name, p.Name, p.Serving(), c.fake.serving("web"))
		}
		if got := c.reasons("Node/phone"); !slices.Equal(got, []string{"RegisteredNode", "NodeNotReady", "NodeReady"}) {
			t.Errorf("events %v", got)
		}
	})
}

// A control plane that starts again keeps the pods of a device that is still
// there, and replaces the ones of a device that left meanwhile.
func TestAdoptionWithNodes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, h := memoryStore(t), newFakeHost()
		c := start(t, s, h, Config{})
		stays, leaves := c.join("stays", 64), c.join("leaves", 64)
		c.apply(placed(options{replicas: 2}, tolerates, prefers))
		c.after(2 * time.Second)
		c.stop()
		stays.quiet()
		leaves.quiet()
		var kept string
		for _, p := range c.pods() {
			if p.Node == "leaves" {
				h.exit(p.Name, 137, "NodeLost")
			} else {
				kept = p.Name
			}
		}
		// Nodes are not on disk, so the next control plane knows none.
		if err := s.Update(func(t *store.Tables) error { t.Nodes.Delete("stays"); t.Nodes.Delete("leaves"); return nil }); err != nil {
			t.Fatal(err)
		}
		h.joined = []host.Event{{Node: "stays", Type: host.NodeJoined, At: stays.joined.UnixMilli(), MemoryMiB: 64}}
		c = start(t, s, h, Config{})
		stays.c = c
		stays.speak()
		c.after(2 * time.Second)
		pods := c.pods()
		if len(pods) != 2 || !slices.ContainsFunc(pods, func(p *store.Pod) bool { return p.Name == kept && p.Starts == 1 && p.Node == "stays" }) ||
			!slices.ContainsFunc(pods, func(p *store.Pod) bool { return p.NodeName() == store.LocalNode && p.Ready }) {
			for _, p := range pods {
				t.Errorf("%s on %q, started %d times", p.Name, p.NodeName(), p.Starts)
			}
		}
	})
}

func TestToleratesFor(t *testing.T) {
	two, nine := 2, 9
	taint := manifest.Taint{Key: manifest.TaintUnreachable, Effect: manifest.NoExecute}
	for name, c := range map[string]struct {
		list   []manifest.Toleration
		want   time.Duration
		always bool
	}{
		"nothing said":    {nil, time.Minute, false},
		"another taint":   {[]manifest.Toleration{{Key: "x", Operator: manifest.OpExists}}, time.Minute, false},
		"no limit":        {[]manifest.Toleration{{Operator: manifest.OpExists}}, 0, true},
		"the shortest":    {[]manifest.Toleration{{Operator: manifest.OpExists, TolerationSeconds: &nine}, {Operator: manifest.OpExists}, {Operator: manifest.OpExists, TolerationSeconds: &two}}, 2 * time.Second, false},
		"another effect":  {[]manifest.Toleration{{Key: taint.Key, Operator: manifest.OpExists, Effect: manifest.NoSchedule}}, time.Minute, false},
		"another value":   {[]manifest.Toleration{{Key: taint.Key, Operator: manifest.OpEqual, Value: "x"}}, time.Minute, false},
		"the same, empty": {[]manifest.Toleration{{Key: taint.Key, Operator: manifest.OpEqual}}, 0, true},
	} {
		s := manifest.PodSpec{Tolerations: c.list}
		if got, always := s.ToleratesFor(taint, time.Minute); got != c.want || always != c.always {
			t.Errorf("%s: got %s, always %v", name, got, always)
		}
	}
}
