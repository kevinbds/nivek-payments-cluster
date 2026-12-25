package controlplane

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
	"github.com/kevinbds/nivek-payments-cluster/internal/service"
)

// The test binary plays the part of the payments-cluster binary: started again
// as the control plane or by it as a pod, it runs the service in its first
// argument. Everything here is real processes, sockets and signals.
const envChild = "CONTROL_PLANE_TEST"

func TestMain(m *testing.M) {
	if os.Getenv(envChild) == "" && os.Getenv("CLUSTER_HOST_DIR") == "" {
		os.Exit(m.Run())
	}
	run, ok := service.Lookup(os.Args[1])
	if !ok {
		fmt.Fprintln(os.Stderr, "no service", os.Args[1])
		os.Exit(2)
	}
	ctx, stop := platform.StopContext(context.Background())
	defer stop()
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	if err := run(ctx, os.Args[2:]); err != nil {
		slog.Error("service stopped", "err", err)
		os.Exit(1)
	}
}

func init() { service.Register("test-pod", testPod) }

// testPod is a small web service that can misbehave when asked.
func testPod(ctx context.Context, _ []string) error {
	port, err := strconv.Atoi(os.Getenv("PORT"))
	if err != nil {
		return err
	}
	if os.Getenv("MODE") == "crash" {
		return errors.New("this revision is broken")
	}
	slog.Info("test pod is up", "version", os.Getenv("VERSION"))
	if os.Getenv("MODE") == "stubborn" {
		ctx = context.WithoutCancel(ctx) // does not care about SIGTERM
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(5 * time.Millisecond) // a request that a sudden death would cut
		_ = json.NewEncoder(w).Encode(map[string]any{"pod": platform.PodName(), "pid": os.Getpid(), "version": os.Getenv("VERSION")})
	})
	var hog [][]byte
	mux.HandleFunc("POST /hog", func(http.ResponseWriter, *http.Request) {
		for range 300 {
			hog = append(hog, bytes.Repeat([]byte{1}, 1<<20))
		}
	})
	mux.HandleFunc("GET /peer", func(w http.ResponseWriter, r *http.Request) {
		res, err := platform.HTTPClient(5 * time.Second).Get("http://web:" + os.Getenv("PORT") + "/")
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer func() { _ = res.Body.Close() }()
		_, _ = io.Copy(w, res.Body)
	})
	return service.ServeHTTP(ctx, port, mux, func(context.Context) error {
		if os.Getenv("MODE") == "never-ready" {
			return errors.New("a dependency is missing")
		}
		return nil
	})
}

// cluster is a control plane in its own process.
type cluster struct {
	t    *testing.T
	dir  string
	env  []string
	base string
	port int // of the test pods
	cmd  *exec.Cmd
	out  *bytes.Buffer
}

func newCluster(t *testing.T, env ...string) *cluster {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	images := filepath.Join(dir, "images")
	if err := errors.Join(os.Mkdir(images, 0o755), os.Symlink(self, filepath.Join(images, "payments-cluster"))); err != nil {
		t.Fatal(err)
	}
	// One port for the API and the pods, as with the defaults: all of them use 8080.
	port := freePort(t)
	c := &cluster{t: t, dir: filepath.Join(dir, "state"), base: fmt.Sprintf("http://127.0.0.1:%d", port), port: port}
	c.env = append([]string{envChild + "=1", "PATH=" + os.Getenv("PATH"), "STATE_DIR=" + c.dir, "IMAGES_DIR=" + images,
		"CONTROL_PLANE_PORT=" + strconv.Itoa(port), "RESTART_BACKOFF=200ms", "RESTART_BACKOFF_MAX=1s"}, env...)
	c.start()
	t.Cleanup(c.stop)
	return c
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", ":0") // free on every address
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return l.Addr().(*net.TCPAddr).Port
}

func (c *cluster) start() {
	c.t.Helper()
	self, _ := os.Executable()
	c.out = &bytes.Buffer{}
	c.cmd = exec.Command(self, "control-plane")
	c.cmd.Env, c.cmd.Stdout, c.cmd.Stderr = c.env, c.out, c.out
	if err := c.cmd.Start(); err != nil {
		c.t.Fatal(err)
	}
	c.eventually("the control plane is ready", func() error {
		res, err := http.Get(c.base + "/readyz")
		if err != nil {
			return err
		}
		defer func() { _ = res.Body.Close() }()
		if res.StatusCode != http.StatusOK {
			return errors.New(res.Status)
		}
		return nil
	})
}

// stop ends the control plane in order, which also ends its pods.
func (c *cluster) stop() {
	if c.cmd == nil {
		return
	}
	_ = c.cmd.Process.Signal(syscall.SIGTERM)
	if err := c.cmd.Wait(); err != nil {
		c.t.Errorf("control plane: %v", err)
	}
	c.cmd = nil
	if left := c.processes(); len(left) > 0 {
		c.t.Errorf("processes left behind: %v", left)
	}
	if c.t.Failed() {
		c.t.Logf("output of the control plane:\n%s", c.out)
	}
}

// crash is SIGKILL: no chance to say goodbye.
func (c *cluster) crash() {
	_ = c.cmd.Process.Kill()
	_ = c.cmd.Wait()
	c.cmd = nil
}

func (c *cluster) processes() (pids []string) {
	entries, _ := os.ReadDir("/proc")
	for _, e := range entries {
		env, err := os.ReadFile("/proc/" + e.Name() + "/environ")
		if err == nil && bytes.Contains(env, []byte("CLUSTER_HOST_DIR="+c.dir+"/host\x00")) {
			pids = append(pids, e.Name())
		}
	}
	return pids
}

// eventually waits for a condition. The limit only matters when it fails.
func (c *cluster) eventually(what string, check func() error) {
	c.t.Helper()
	var err error
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if err = check(); err == nil {
			return
		}
	}
	out := ""
	if c.out != nil && c.cmd == nil {
		out = c.out.String()
	}
	c.t.Fatalf("not reached: %s: %v\n%s", what, err, out)
}

func (c *cluster) call(method, path, body string, status int, into any) {
	c.t.Helper()
	req, err := http.NewRequest(method, c.base+path, strings.NewReader(body))
	if err != nil {
		c.t.Fatal(err)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	b, _ := io.ReadAll(res.Body)
	if res.StatusCode != status {
		c.t.Fatalf("%s %s: %s\n%s", method, path, res.Status, b)
	}
	if into != nil {
		if err := json.Unmarshal(b, into); err != nil {
			c.t.Fatalf("%s %s: %v\n%s", method, path, err, b)
		}
	}
}

type podInfo struct {
	Name, Deployment, Hash, Phase, Reason, Message string
	Ready                                          bool
	Restarts                                       int
	LastExit                                       *struct {
		Code   int
		Reason string
	}
	Memory struct{ UsedBytes int64 }
}

func (c *cluster) pods(deployment string) []podInfo {
	c.t.Helper()
	var list struct{ Items []podInfo }
	c.call("GET", "/api/pods", "", http.StatusOK, &list)
	return slices.DeleteFunc(list.Items, func(p podInfo) bool { return p.Deployment != deployment })
}

func (c *cluster) ready(deployment string, n int) []podInfo {
	c.t.Helper()
	var pods []podInfo
	c.eventually(fmt.Sprintf("%d ready pods of %s", n, deployment), func() error {
		pods = c.pods(deployment)
		ready := 0
		for _, p := range pods {
			if p.Ready {
				ready++
			}
		}
		if ready != n || len(pods) != n {
			return fmt.Errorf("%+v", pods)
		}
		return nil
	})
	return pods
}

type deploymentInfo struct {
	Status struct {
		AvailableReplicas int
		Rollout           struct {
			Hash, FailedHash string
			Complete         bool
			Revision         int
		}
	}
}

func (c *cluster) deployment(name string) (d deploymentInfo) {
	c.t.Helper()
	c.call("GET", "/api/deployments/"+name, "", http.StatusOK, &d)
	return d
}

// web is the address of a service, as its clients see it.
func (c *cluster) web(name string) string {
	c.t.Helper()
	var addresses map[string]string
	b, err := os.ReadFile(filepath.Join(c.dir, "host", "services.json"))
	if err == nil {
		err = json.Unmarshal(b, &addresses)
	}
	if err != nil {
		c.t.Fatal(err)
	}
	return fmt.Sprintf("http://%s:%d", addresses[name], c.port)
}

type answer struct {
	Pod, Version string
	Pid          int
}

func get(client *http.Client, url string) (a answer, err error) {
	res, err := client.Get(url)
	if err != nil {
		return a, err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusOK {
		return a, errors.New(res.Status)
	}
	return a, json.NewDecoder(res.Body).Decode(&a)
}

type options struct {
	name, version, mode, extra, memory string
	replicas                           int
}

func (c *cluster) yaml(o options) string {
	if o.memory == "" {
		o.memory = "128Mi"
	}
	return fmt.Sprintf(`
apiVersion: v1
kind: Service
metadata: {name: %[1]s}
spec: {selector: {app: %[1]s}, ports: [{port: %[7]d}]}
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: %[1]s}
spec:
  replicas: %[2]d
  selector: {matchLabels: {app: %[1]s}}
  strategy: {rollingUpdate: {maxSurge: 1, maxUnavailable: 0}}
%[5]s
  template:
    metadata: {labels: {app: %[1]s}}
    spec:
      terminationGracePeriodSeconds: 2
      containers:
        - name: main
          image: payments-cluster:dev
          args: [test-pod]
          env:
            - {name: VERSION, value: "%[3]s"}
            - {name: MODE, value: "%[4]s"}
            - {name: PORT, value: "%[7]d"}
          resources: {limits: {memory: %[6]s}}
          readinessProbe: {httpGet: {path: /readyz, port: %[7]d}, periodSeconds: 1}
          livenessProbe: {httpGet: {path: /healthz, port: %[7]d}, periodSeconds: 5}
`, o.name, o.replicas, o.version, o.mode, o.extra, o.memory, c.port)
}

func (c *cluster) apply(o options) {
	c.t.Helper()
	c.call("PUT", "/api/manifests", c.yaml(o), http.StatusOK, nil)
}

func names(pods []podInfo) (out []string) {
	for _, p := range pods {
		out = append(out, p.Name)
	}
	return out
}

func TestPodsAreReplacedAndRestarted(t *testing.T) {
	c := newCluster(t)
	c.apply(options{name: "web", version: "v1", replicas: 2})
	before := c.ready("web", 2)

	// Deleted: another pod takes its place.
	c.call("DELETE", "/api/pods/"+before[0].Name, "", http.StatusAccepted, nil)
	c.eventually("a new pod", func() error {
		after := c.ready("web", 2)
		if slices.Contains(names(after), before[0].Name) || !slices.Contains(names(after), before[1].Name) {
			return fmt.Errorf("%v became %v", names(before), names(after))
		}
		return nil
	})

	// Killed from outside: the same pod starts again.
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	victim, err := get(client, c.web("web")+"/")
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Kill(victim.Pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	c.eventually("a restart in place", func() error {
		for _, p := range c.ready("web", 2) {
			if p.Name == victim.Pod && p.Restarts == 1 && p.LastExit.Reason == "Killed" && p.LastExit.Code == 137 {
				return nil
			}
		}
		return fmt.Errorf("%+v", c.pods("web"))
	})

	// Out of memory: the limit ends the pod, and the reason says so.
	res, err := client.Post(c.web("web")+"/hog", "", nil)
	if err == nil {
		_ = res.Body.Close()
	}
	c.eventually("a pod killed for its memory", func() error {
		for _, p := range c.pods("web") {
			if p.LastExit != nil && p.LastExit.Reason == "OOMKilled" {
				return nil
			}
		}
		return fmt.Errorf("%+v", c.pods("web"))
	})
	c.ready("web", 2)

	// A pod finds a service by name and through ready pods only.
	c.eventually("a pod calls a service", func() error { _, err := get(client, c.web("web")+"/peer"); return err })
}

func TestAPILeavesItsPortToThePods(t *testing.T) {
	t.Setenv("LISTEN_HOST", "")
	l, err := listen(0)
	if err != nil {
		t.Fatal(err)
	}
	_ = l.Close()
	if a := l.Addr().(*net.TCPAddr); !a.IP.IsLoopback() {
		t.Errorf("without LISTEN_HOST the API listens on %s", a)
	}

	c := newCluster(t)
	c.apply(options{name: "web", version: "v1", replicas: 2})
	for _, p := range c.ready("web", 2) {
		if p.Restarts != 0 {
			t.Errorf("%s started %d times", p.Name, p.Restarts+1)
		}
	}
	if a, err := get(http.DefaultClient, c.web("web")+"/"); err != nil || a.Version != "v1" {
		t.Errorf("answer %+v, %v", a, err)
	}
}

func TestPodThatDoesNotStopIsKilled(t *testing.T) {
	c := newCluster(t)
	c.apply(options{name: "web", version: "v1", mode: "stubborn", replicas: 1})
	c.ready("web", 1)
	pids := c.processes()
	began := time.Now()
	c.call("PUT", "/api/deployments/web/scale", `{"replicas": 0}`, http.StatusOK, nil)
	c.eventually("the pod ended", func() error {
		if len(c.processes()) > 0 || len(c.pods("web")) > 0 {
			return errors.New("still there")
		}
		return nil
	})
	if took := time.Since(began); len(pids) != 1 || took < 2*time.Second {
		t.Errorf("process %v was killed after %s, before the end of its grace period", pids, took)
	}
}

func TestRolloutWithoutLosingARequest(t *testing.T) {
	c := newCluster(t)
	c.apply(options{name: "web", version: "v1", replicas: 3})
	c.ready("web", 3)

	url := c.web("web") + "/"
	var stop atomic.Bool
	var served atomic.Int64
	var clients sync.WaitGroup
	for i := range 4 {
		// Half of the clients keep their connections, as services do.
		client := &http.Client{Transport: &http.Transport{DisableKeepAlives: i%2 == 0}, Timeout: 5 * time.Second}
		clients.Go(func() {
			defer client.CloseIdleConnections()
			for !stop.Load() {
				if _, err := get(client, url); err != nil {
					t.Errorf("request lost after %d: %v", served.Load(), err)
					return
				}
				served.Add(1)
			}
		})
	}
	least := 3
	c.apply(options{name: "web", version: "v2", replicas: 3})
	c.eventually("revision 2 is complete", func() error {
		d := c.deployment("web")
		least = min(least, d.Status.AvailableReplicas)
		if r := d.Status.Rollout; r.Revision != 2 || !r.Complete {
			return fmt.Errorf("%+v", r)
		}
		return nil
	})
	c.ready("web", 3)
	stop.Store(true)
	clients.Wait()
	if least < 3 {
		t.Errorf("availability went down to %d", least)
	}
	if a, err := get(http.DefaultClient, url); err != nil || a.Version != "v2" {
		t.Errorf("answer %+v, %v", a, err)
	}
	t.Logf("%d requests served during the rollout", served.Load())
}

func TestBrokenRevisionDoesNotTakeDownTheOldOne(t *testing.T) {
	for _, mode := range []string{"crash", "never-ready"} {
		t.Run(mode, func(t *testing.T) {
			c := newCluster(t)
			o := options{name: "web", version: "v1", replicas: 2, extra: "  progressDeadlineSeconds: 4"}
			c.apply(o)
			old := c.ready("web", 2)
			o.version, o.mode = "v2", mode
			c.apply(o)
			c.eventually("the rollout was tried and rolled back", func() error {
				d := c.deployment("web")
				if d.Status.AvailableReplicas < 2 {
					t.Fatalf("only %d replicas available", d.Status.AvailableReplicas)
				}
				if a, err := get(http.DefaultClient, c.web("web")+"/"); err != nil || a.Version != "v1" {
					t.Fatalf("answer %+v, %v", a, err)
				}
				if r := d.Status.Rollout; r.FailedHash == "" || !r.Complete || r.Hash != old[0].Hash {
					return fmt.Errorf("%+v", r)
				}
				return nil
			})
			if now := c.ready("web", 2); !slices.Equal(names(now), names(old)) {
				t.Errorf("the old pods must be the same: %v became %v", names(old), names(now))
			}
		})
	}
}

func TestControlPlaneCrashIsNotNoticedByThePods(t *testing.T) {
	c := newCluster(t)
	c.apply(options{name: "web", version: "v1", replicas: 3})
	before := c.ready("web", 3)
	pids := c.processes()

	c.crash()
	if now := c.processes(); !slices.Equal(now, pids) {
		t.Fatalf("pods must survive: %v became %v", pids, now)
	}
	// One of them ends while nobody looks.
	lost, _ := strconv.Atoi(pids[0])
	if err := syscall.Kill(lost, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	c.start()
	after := c.ready("web", 3)
	if !slices.Equal(names(after), names(before)) {
		t.Errorf("pods %v became %v", names(before), names(after))
	}
	now := c.processes()
	for _, pid := range pids[1:] {
		if !slices.Contains(now, pid) {
			t.Errorf("process %s was replaced, %v are running", pid, now)
		}
	}
	if len(now) != 3 {
		t.Errorf("%d processes", len(now))
	}
	restarts := 0
	for _, p := range after {
		restarts += p.Restarts
	}
	if restarts != 1 {
		t.Errorf("%d restarts, only one pod died", restarts)
	}
	// The adopted pods are managed as before, and still show their output.
	res, err := http.Get(c.base + "/api/pods/" + after[0].Name + "/logs")
	if err != nil {
		t.Fatal(err)
	}
	logs, _ := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if !strings.Contains(string(logs), "test pod is up") {
		t.Errorf("logs of an adopted pod: %q", logs)
	}
	c.apply(options{name: "web", version: "v2", replicas: 1})
	c.eventually("the next revision", func() error {
		a, err := get(http.DefaultClient, c.web("web")+"/")
		if err == nil && a.Version != "v2" {
			err = fmt.Errorf("version %s", a.Version)
		}
		return err
	})
	c.ready("web", 1)
}

// refused starts another control plane that must give up, and returns why.
func (c *cluster) refused(env ...string) string {
	c.t.Helper()
	self, _ := os.Executable()
	ctx, cancel := context.WithTimeout(c.t.Context(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, self, "control-plane")
	cmd.Env = append(slices.Clone(c.env), env...)
	out, err := cmd.CombinedOutput()
	if err == nil || ctx.Err() != nil {
		c.t.Errorf("the control plane did not give up: %v", err)
	}
	return string(out)
}

func TestSecondControlPlaneLeavesThePodsAlone(t *testing.T) {
	c := newCluster(t)
	c.apply(options{name: "web", version: "v1", replicas: 1})
	c.ready("web", 1)
	pids := c.processes()
	if out := c.refused("CONTROL_PLANE_PORT=" + strconv.Itoa(freePort(t))); !strings.Contains(out, "another control plane uses") {
		t.Errorf("output %s", out)
	}
	if now := c.processes(); !slices.Equal(now, pids) {
		t.Errorf("processes %v became %v", pids, now)
	}
	if p := c.ready("web", 1)[0]; p.Restarts != 0 {
		t.Errorf("%d restarts", p.Restarts)
	}
}

func TestTakenPortDoesNotEndThePods(t *testing.T) {
	c := newCluster(t)
	c.apply(options{name: "web", version: "v1", replicas: 1})
	c.ready("web", 1)
	pids := c.processes()
	c.crash()
	l, err := net.Listen("tcp", strings.TrimPrefix(c.base, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	if out := c.refused(); !strings.Contains(out, "address already in use") {
		t.Errorf("output %s", out)
	}
	_ = l.Close()
	if now := c.processes(); !slices.Equal(now, pids) {
		t.Errorf("processes %v became %v", pids, now)
	}
	c.start()
	if p := c.ready("web", 1)[0]; p.Restarts != 0 {
		t.Errorf("%d restarts", p.Restarts)
	}
}

func TestBudgetKeepsPodsPending(t *testing.T) {
	c := newCluster(t, "CLUSTER_MEMORY_MIB=300")
	c.apply(options{name: "web", version: "v1", replicas: 3})
	c.eventually("two pods run and one waits", func() error {
		ready, pending := 0, 0
		for _, p := range c.pods("web") {
			switch {
			case p.Ready:
				ready++
			case p.Phase == "Pending" && p.Reason == "Unschedulable" && p.Message == "Insufficient memory: needs 128Mi, 44Mi of 300Mi are free":
				pending++
			}
		}
		if ready != 2 || pending != 1 {
			return fmt.Errorf("%+v", c.pods("web"))
		}
		return nil
	})
	if n := len(c.processes()); n != 2 {
		t.Errorf("%d processes", n)
	}
	c.apply(options{name: "other", version: "v1", replicas: 1})
	c.call("PUT", "/api/deployments/web/scale", `{"replicas": 1}`, http.StatusOK, nil)
	c.ready("web", 1)
	c.ready("other", 1)
}

func TestAPI(t *testing.T) {
	c := newCluster(t)

	// The stream shows what happened before and what happens now.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/api/events?follow=1", nil)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	events := bufio.NewScanner(res.Body)
	c.apply(options{name: "web", version: "v1", replicas: 1})
	seen := []string{}
	for events.Scan() {
		var e struct{ Reason, Object string }
		if err := json.Unmarshal(events.Bytes(), &e); err != nil {
			t.Fatalf("%v: %s", err, events.Bytes())
		}
		if seen = append(seen, e.Reason); e.Reason == "RolloutComplete" {
			break
		}
	}
	for _, want := range []string{"ScalingReplicaSet", "SuccessfulCreate", "Scheduled", "Started", "Ready", "RolloutComplete"} {
		if !slices.Contains(seen, want) {
			t.Errorf("no event %s in %v", want, seen)
		}
	}

	// All or nothing: the good document must not be applied with the bad one.
	good := c.yaml(options{name: "good", version: "v1", replicas: 1})
	var refused struct {
		Problems []struct {
			Document, Line int
			Path, Message  string
		}
	}
	c.call("PUT", "/api/manifests", good+"---\n"+strings.Replace(good, "maxSurge", "maxsurge", 1), http.StatusUnprocessableEntity, &refused)
	if n := len(refused.Problems); n == 0 || refused.Problems[n-1].Path != "spec.strategy.rollingUpdate.maxsurge" || refused.Problems[n-1].Document != 4 {
		t.Errorf("problems %+v", refused.Problems)
	}
	c.call("GET", "/api/deployments/good", "", http.StatusNotFound, nil)
	c.call("PUT", "/api/manifests", "a: [", http.StatusBadRequest, nil)
	c.call("PUT", "/api/deployments/web/scale", `{"replicas": -1}`, http.StatusBadRequest, nil)
	c.call("PUT", "/api/deployments/web/scale", `{}`, http.StatusBadRequest, nil)
	c.call("PUT", "/api/deployments/nobody/scale", `{"replicas": 1}`, http.StatusNotFound, nil)
	c.call("DELETE", "/api/pods/nobody", "", http.StatusNotFound, nil)
	c.call("GET", "/api/pods/nobody/logs", "", http.StatusNotFound, nil)

	var applied struct {
		Items []struct{ Kind, Name, Result string }
	}
	c.call("PUT", "/api/manifests", c.yaml(options{name: "web", version: "v1", replicas: 1}), http.StatusOK, &applied)
	for _, i := range applied.Items {
		if i.Result != "unchanged" {
			t.Errorf("%+v", i)
		}
	}
	c.call("PUT", "/api/manifests?prune=true", good, http.StatusOK, nil)
	c.call("GET", "/api/deployments/web", "", http.StatusNotFound, nil)
	c.ready("good", 1)
	c.ready("web", 0)

	var state struct {
		Memory struct{ BudgetBytes, ReservedBytes int64 }
		Pods   struct{ Total, Ready int }
	}
	c.call("GET", "/api/cluster", "", http.StatusOK, &state)
	if state.Memory.ReservedBytes != 128<<20 || state.Memory.BudgetBytes != 2560<<20 || state.Pods.Ready != 1 {
		t.Errorf("cluster %+v", state)
	}
}

// The same control plane inside this process, to look at its goroutines.
func TestNothingRunsAfterTheEnd(t *testing.T) {
	self, _ := os.Executable()
	dir := t.TempDir()
	if err := os.Symlink(self, filepath.Join(dir, "payments-cluster")); err != nil {
		t.Fatal(err)
	}
	c := &cluster{t: t, dir: filepath.Join(dir, "state"), port: freePort(t)}
	api := freePort(t)
	c.base = fmt.Sprintf("http://127.0.0.1:%d", api)
	for k, v := range map[string]string{"STATE_DIR": c.dir, "IMAGES_DIR": dir, "LISTEN_HOST": "127.0.0.1", "CONTROL_PLANE_PORT": strconv.Itoa(api)} {
		t.Setenv(k, v)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	file := filepath.Join(dir, "web.yaml")
	if err := os.WriteFile(file, []byte(c.yaml(options{name: "web", version: "v1", replicas: 2})), 0o644); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- run(ctx, []string{"-manifests", file}) }()
	c.eventually("the API answers", func() error {
		res, err := http.Get(c.base + "/readyz")
		if err != nil {
			return err
		}
		_ = res.Body.Close()
		return nil
	})
	c.ready("web", 2)
	if _, err := get(http.DefaultClient, c.web("web")+"/"); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	http.DefaultClient.CloseIdleConnections()
	if left := c.processes(); len(left) > 0 {
		t.Errorf("processes left behind: %v", left)
	}
	ours := func() (left []string) {
		buf := make([]byte, 1<<20)
		for stack := range strings.SplitSeq(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
			if !strings.Contains(stack, "testing.") && (strings.Contains(stack, "nivek-payments-cluster") || strings.Contains(stack, "net/http")) {
				left = append(left, stack)
			}
		}
		return left
	}
	for end := time.Now().Add(5 * time.Second); len(ours()) > 0; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("goroutines left behind:\n%s", strings.Join(ours(), "\n\n"))
		}
	}
}
