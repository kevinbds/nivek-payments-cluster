// Package api is the HTTP API of the control plane, described in
// docs/contracts.md.
package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/controller"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/journal"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/store"
)

const (
	maxBody      = 1 << 20
	writeTimeout = 30 * time.Second // for one line of a stream
)

type server struct {
	c    *controller.Cluster
	done <-chan struct{} // ends the streams when the control plane stops
}

// New returns the handler of every route under /api/.
func New(c *controller.Cluster, done <-chan struct{}) http.Handler {
	s := &server{c: c, done: done}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/cluster", s.cluster)
	mux.HandleFunc("GET /api/deployments", s.deployments)
	mux.HandleFunc("GET /api/deployments/{name}", s.deployment)
	mux.HandleFunc("PUT /api/deployments/{name}/scale", s.scale)
	mux.HandleFunc("POST /api/deployments/{name}/start", s.start)
	mux.HandleFunc("PUT /api/manifests", s.apply)
	mux.HandleFunc("GET /api/nodes", s.nodes)
	mux.HandleFunc("GET /api/services", s.services)
	mux.HandleFunc("GET /api/pods", s.pods)
	mux.HandleFunc("DELETE /api/pods/{name}", s.deletePod)
	mux.HandleFunc("GET /api/pods/{name}/logs", s.logs)
	mux.HandleFunc("GET /api/events", s.events)
	return mux
}

// SameMachine refuses requests to another host name while the API listens only
// on this machine. A web page can point a name of its own to 127.0.0.1, and the
// browser would then let it use the API like a page of the same origin.
func SameMachine(listens net.Addr, h http.Handler) http.Handler {
	if a, ok := listens.(*net.TCPAddr); !ok || !a.IP.IsLoopback() {
		return h
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name := (&url.URL{Host: r.Host}).Hostname()
		if name != "localhost" && !net.ParseIP(name).IsLoopback() {
			reply(w, http.StatusForbidden, map[string]any{"error": fmt.Sprintf("the API is only for this machine, not for %q", name)})
			return
		}
		h.ServeHTTP(w, r)
	})
}

func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Warn("answer not written", "err", err)
	}
}

func fail(w http.ResponseWriter, err error) {
	var tooLarge *http.MaxBytesError
	var problems manifest.Problems
	body := map[string]any{"error": err.Error()}
	status := http.StatusBadRequest
	switch {
	case errors.Is(err, controller.ErrNotFound):
		status = http.StatusNotFound
	case errors.As(err, &tooLarge):
		status = http.StatusRequestEntityTooLarge
	case errors.As(err, &problems):
		status = http.StatusUnprocessableEntity
		body["problems"] = problems
	case errors.Is(err, store.ErrNotSaved):
		status = http.StatusInternalServerError
	}
	reply(w, status, body)
}

func (s *server) apply(w http.ResponseWriter, r *http.Request) {
	prune := false
	if v := r.URL.Query().Get("prune"); v != "" {
		var err error
		if prune, err = strconv.ParseBool(v); err != nil {
			fail(w, errors.New("prune must be true or false"))
			return
		}
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		fail(w, err)
		return
	}
	objects, err := manifest.Parse(body)
	if err != nil {
		fail(w, err)
		return
	}
	results, err := s.c.Apply(objects, prune)
	if err != nil {
		fail(w, err)
		return
	}
	reply(w, http.StatusOK, map[string]any{"items": results})
}

func (s *server) deployments(w http.ResponseWriter, _ *http.Request) {
	items := []deploymentView{}
	s.c.Store.View(func(t *store.Tables) {
		for _, d := range t.Deployments.List() {
			items = append(items, viewDeployment(t, d))
		}
	})
	reply(w, http.StatusOK, map[string]any{"items": items})
}

func (s *server) deployment(w http.ResponseWriter, r *http.Request) {
	s.replyDeployment(w, http.StatusOK, r.PathValue("name"))
}

func (s *server) replyDeployment(w http.ResponseWriter, status int, name string) {
	var v deploymentView
	err := controller.ErrNotFound
	s.c.Store.View(func(t *store.Tables) {
		if d := t.Deployments.Get(name); d != nil {
			v, err = viewDeployment(t, d), nil
		}
	})
	if err != nil {
		fail(w, err)
		return
	}
	reply(w, status, v)
}

func (s *server) scale(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Replicas *int `json:"replicas"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil {
		fail(w, err)
		return
	}
	if body.Replicas == nil {
		fail(w, errors.New(`the body must be {"replicas": <number>}`))
		return
	}
	if err := s.c.Scale(r.PathValue("name"), *body.Replicas); err != nil {
		fail(w, err)
		return
	}
	s.replyDeployment(w, http.StatusOK, r.PathValue("name"))
}

func (s *server) start(w http.ResponseWriter, r *http.Request) {
	if err := s.c.Start(r.PathValue("name")); err != nil {
		fail(w, err)
		return
	}
	s.replyDeployment(w, http.StatusAccepted, r.PathValue("name"))
}

func (s *server) services(w http.ResponseWriter, _ *http.Request) {
	items := []serviceView{}
	s.c.Store.View(func(t *store.Tables) {
		for _, v := range t.Services.List() {
			items = append(items, viewService(t, v))
		}
	})
	reply(w, http.StatusOK, map[string]any{"items": items})
}

func (s *server) nodes(w http.ResponseWriter, _ *http.Request) {
	items := []nodeView{}
	s.c.Store.View(func(t *store.Tables) {
		reserved, used := controller.MemoryInUse(t), s.used(t)
		for _, n := range t.Nodes.List() {
			items = append(items, viewNode(n, s.c.HeardFrom(n.Name), reserved[n.Name], used[n.Name]))
		}
	})
	reply(w, http.StatusOK, map[string]any{"items": items})
}

// used adds up the last measurements of the pods, by node.
func (s *server) used(t *store.Tables) map[string]int64 {
	sum := map[string]int64{}
	for _, p := range t.Pods.List() {
		sum[p.NodeName()] += used(p, s.c.Output)
	}
	return sum
}

func (s *server) pods(w http.ResponseWriter, _ *http.Request) {
	items := []podView{}
	s.c.Store.View(func(t *store.Tables) {
		for _, p := range t.Pods.List() {
			items = append(items, viewPod(p, s.c.Output))
		}
	})
	reply(w, http.StatusOK, map[string]any{"items": items})
}

func (s *server) deletePod(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if err := s.c.DeletePod(name); err != nil {
		fail(w, err)
		return
	}
	reply(w, http.StatusAccepted, map[string]any{"name": name, "phase": "Terminating"})
}

func (s *server) cluster(w http.ResponseWriter, _ *http.Request) {
	var v clusterView
	s.c.Store.View(func(t *store.Tables) {
		reserved, used := controller.MemoryInUse(t), s.used(t)
		for _, n := range t.Nodes.List() {
			v.Memory.BudgetBytes += n.Memory
			v.Memory.ReservedBytes += reserved[n.Name]
			v.Memory.UsedBytes += used[n.Name]
			v.Nodes.Total++
			if n.Ready {
				v.Nodes.Ready++
			}
		}
		for _, p := range t.Pods.List() {
			v.Pods.Total++
			if p.Serving() {
				v.Pods.Ready++
			}
			if !p.Scheduled {
				v.Pods.Pending++
			}
		}
	})
	reply(w, http.StatusOK, v)
}

// stream writes until next has nothing more to wait for. next returns what is
// new and a channel that closes when there is more, or nil to stop.
func (s *server) stream(w http.ResponseWriter, r *http.Request, contentType string, follow bool, next func() ([]byte, <-chan struct{})) {
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Cache-Control", "no-store")
	control := http.NewResponseController(w)
	for {
		b, more := next()
		// A client that stops reading must not hold this forever.
		_ = control.SetWriteDeadline(time.Now().Add(writeTimeout))
		if _, err := w.Write(b); err != nil || control.Flush() != nil {
			return
		}
		if !follow || more == nil {
			return
		}
		select {
		case <-more:
		case <-r.Context().Done():
			return
		case <-s.done:
			return
		}
	}
}

func (s *server) events(w http.ResponseWriter, r *http.Request) {
	last := int64(0)
	s.stream(w, r, "application/x-ndjson", flag(r, "follow"), func() ([]byte, <-chan struct{}) {
		events, more := s.c.Events.After(last)
		var b []byte
		for _, e := range events {
			line, err := json.Marshal(e)
			if err != nil {
				continue
			}
			b, last = append(append(b, line...), '\n'), e.ID
		}
		return b, more
	})
}

// logs has the parameters of the Kubernetes API: follow, tailLines and
// timestamps.
func (s *server) logs(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	tail := -1
	if v := r.URL.Query().Get("tailLines"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			fail(w, errors.New("tailLines must be a number that is not negative"))
			return
		}
		tail = n
	}
	exists := func() (ok bool) {
		s.c.Store.View(func(t *store.Tables) { ok = t.Pods.Get(name) != nil })
		return ok
	}
	if !exists() {
		fail(w, controller.ErrNotFound)
		return
	}
	last, first := int64(0), true
	s.stream(w, r, "text/plain; charset=utf-8", flag(r, "follow"), func() ([]byte, <-chan struct{}) {
		lines, more := s.c.Output.After(name, last)
		if !exists() {
			// Asked after the output, so a pod that goes away now closes more.
			s.c.Output.Forget(name)
			more = nil
		}
		if n := len(lines); n > 0 {
			last = lines[n-1].N
			if first && tail >= 0 {
				lines = lines[max(0, n-tail):]
			}
		}
		first = false
		return format(lines, flag(r, "timestamps")), more
	})
}

func format(lines []journal.Line, timestamps bool) []byte {
	var b []byte
	for _, l := range lines {
		if timestamps {
			b = append(l.At.UTC().AppendFormat(b, "2006-01-02T15:04:05.000Z07:00"), ' ')
		}
		b = append(append(b, l.Text...), '\n')
	}
	return b
}

func flag(r *http.Request, name string) bool {
	v, err := strconv.ParseBool(r.URL.Query().Get(name))
	return err == nil && v
}
