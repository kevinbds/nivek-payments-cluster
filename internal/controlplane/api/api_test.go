package api

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/controller"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/journal"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/store"
)

// These tests are about HTTP, so no controller runs: the pods are written by
// hand. The integration test of the package above has the whole system.
func newServer(t *testing.T) (*controller.Cluster, *httptest.Server, func()) {
	t.Helper()
	state, err := store.Open("")
	if err != nil {
		t.Fatal(err)
	}
	c := controller.New(state, nil, controller.Config{})
	done := make(chan struct{})
	srv := httptest.NewServer(New(c, done))
	t.Cleanup(srv.Close)
	return c, srv, func() { close(done) }
}

func addPod(t *testing.T, c *controller.Cluster, name string, state store.PodState) {
	t.Helper()
	objects, err := manifest.Parse([]byte(`
apiVersion: apps/v1
kind: Deployment
metadata: {name: web}
spec:
  selector: {matchLabels: {app: web}}
  template:
    metadata: {labels: {app: web}}
    spec: {containers: [{name: web, image: web, resources: {limits: {memory: 64Mi}}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	template := objects[0].Value.(*manifest.Deployment).Spec.Template
	if err := c.Store.Update(func(t *store.Tables) error {
		t.Pods.Put(name, &store.Pod{Name: name, Deployment: "web", Template: &template, State: state, Scheduled: true})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	res, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, string(b)
}

func TestLogs(t *testing.T) {
	c, srv, _ := newServer(t)
	addPod(t, c, "web-1", store.PodRunning)
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for i := range 5 {
		c.Output.Append("web-1", at, "stdout", fmt.Sprintf("line %d", i))
	}
	for query, want := range map[string]string{
		"":                             "line 0\nline 1\nline 2\nline 3\nline 4\n",
		"?tailLines=2":                 "line 3\nline 4\n",
		"?tailLines=0":                 "",
		"?tailLines=99":                "line 0\nline 1\nline 2\nline 3\nline 4\n",
		"?tailLines=1&timestamps=true": "2026-01-02T03:04:05.000Z line 4\n",
	} {
		if status, got := get(t, srv.URL+"/api/pods/web-1/logs"+query); status != http.StatusOK || got != want {
			t.Errorf("%q: %d %q", query, status, got)
		}
	}
	if status, _ := get(t, srv.URL+"/api/pods/web-1/logs?tailLines=-1"); status != http.StatusBadRequest {
		t.Errorf("status %d", status)
	}
}

func follow(t *testing.T, url string) *bufio.Scanner {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = res.Body.Close() })
	return bufio.NewScanner(res.Body)
}

func TestFollowEndsWithThePod(t *testing.T) {
	c, srv, _ := newServer(t)
	addPod(t, c, "web-1", store.PodRunning)
	c.Output.Append("web-1", time.Now(), "stdout", "before")
	// The headers arrive after the first look at the output.
	lines := follow(t, srv.URL+"/api/pods/web-1/logs?follow=true&tailLines=0")
	c.Output.Append("web-1", time.Now(), "stdout", "after")
	if !lines.Scan() || lines.Text() != "after" {
		t.Fatalf("got %q, %v", lines.Text(), lines.Err())
	}
	_ = c.Store.Update(func(t *store.Tables) error { t.Pods.Delete("web-1"); return nil })
	c.Output.Forget("web-1")
	if lines.Scan() || lines.Err() != nil {
		t.Errorf("got %q, %v", lines.Text(), lines.Err())
	}
}

func TestFollowEndsWithTheControlPlane(t *testing.T) {
	c, srv, stop := newServer(t)
	c.Events.Add(journal.Normal, "First", "Pod/x", "")
	lines := follow(t, srv.URL+"/api/events?follow=1")
	for _, want := range []string{"First", "Second"} {
		var e journal.Event
		if !lines.Scan() || json.Unmarshal(lines.Bytes(), &e) != nil || e.Reason != want {
			t.Fatalf("want %s, got %q, %v", want, lines.Text(), lines.Err())
		}
		c.Events.Add(journal.Normal, "Second", "Pod/x", "")
	}
	stop()
	for lines.Scan() { // the second one was added twice
	}
	if lines.Err() != nil {
		t.Error(lines.Err())
	}
}

func TestMemoryOfAPodThatDoesNotRun(t *testing.T) {
	c, srv, _ := newServer(t)
	addPod(t, c, "web-1", store.PodRunning)
	addPod(t, c, "web-2", store.PodWaiting)
	c.Output.SetMemory("web-1", 10<<20)
	c.Output.SetMemory("web-2", 20<<20)
	_, body := get(t, srv.URL+"/api/cluster")
	var v clusterView
	if err := json.Unmarshal([]byte(body), &v); err != nil || v.Memory.UsedBytes != 10<<20 || v.Memory.ReservedBytes != 128<<20 {
		t.Errorf("%s %v", body, err)
	}
}

func TestNodes(t *testing.T) {
	c, srv, _ := newServer(t)
	addPod(t, c, "web-1", store.PodRunning)
	addPod(t, c, "web-2", store.PodRunning)
	c.Output.SetMemory("web-2", 20<<20)
	_ = c.Store.Update(func(t *store.Tables) error {
		t.Nodes.Put("phone", &store.Node{Name: "phone", Memory: 128 << 20, Taints: []manifest.Taint{{Key: manifest.TaintGuest, Effect: manifest.NoSchedule}}})
		t.Pods.Modify("web-2", func(p *store.Pod) { p.Node, p.Ready, p.Unreachable = "phone", true, true })
		return nil
	})
	var v struct{ Items []nodeView }
	_, body := get(t, srv.URL+"/api/nodes")
	if err := json.Unmarshal([]byte(body), &v); err != nil || len(v.Items) != 2 {
		t.Fatalf("%s %v", body, err)
	}
	local, phone := v.Items[0], v.Items[1]
	if local.Name != store.LocalNode || local.Status != "Ready" || local.HeardAt != nil || local.Memory.ReservedBytes != 64<<20 {
		t.Errorf("%+v", local)
	}
	if phone.Status != "NotReady" || len(phone.Taints) != 1 || phone.Memory != (nodeMemory{128 << 20, 64 << 20, 20 << 20}) {
		t.Errorf("%+v", phone)
	}
	var pods struct{ Items []podView }
	_, body = get(t, srv.URL+"/api/pods")
	if err := json.Unmarshal([]byte(body), &pods); err != nil || pods.Items[0].Node != store.LocalNode || pods.Items[1].Node != "phone" ||
		pods.Items[1].Ready || pods.Items[1].Reason != store.ReasonNodeNotReady {
		t.Errorf("%s %v", body, err)
	}
}

// A page whose name was changed to point here sends its own name as the host.
func TestOnlyThisMachine(t *testing.T) {
	ok := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	loopback, all := &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 8080}, &net.TCPAddr{IP: net.IPv4zero, Port: 8080}
	for _, c := range []struct {
		listens *net.TCPAddr
		host    string
		want    int
	}{
		{loopback, "localhost:8080", http.StatusOK},
		{loopback, "127.0.0.1:8080", http.StatusOK},
		{loopback, "[::1]:8080", http.StatusOK},
		{loopback, "localhost", http.StatusOK},
		{loopback, "evil.example:8080", http.StatusForbidden},
		{loopback, "192.0.2.2:8080", http.StatusForbidden},
		{all, "devbox:8080", http.StatusOK},
	} {
		r := httptest.NewRequest(http.MethodPut, "/api/manifests", nil)
		r.Host = c.host
		w := httptest.NewRecorder()
		SameMachine(c.listens, ok).ServeHTTP(w, r)
		if w.Code != c.want {
			t.Errorf("listening on %s, host %s: %d %s", c.listens, c.host, w.Code, w.Body)
		}
	}
}

func TestBodyLimit(t *testing.T) {
	_, srv, _ := newServer(t)
	req, _ := http.NewRequest(http.MethodPut, srv.URL+"/api/manifests", strings.NewReader("# "+strings.Repeat("x", maxBody)))
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode != http.StatusRequestEntityTooLarge {
		t.Error(res.Status)
	}
}
