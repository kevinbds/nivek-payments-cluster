//go:build js && wasm

// Command control is the smallest control plane a test needs: it exposes the
// kernel API (globalThis.podhost) over HTTP and decides nothing.
package main

import (
	"encoding/json"
	"io"
	"log"
	"net/http"
	"sync"
	"syscall/js"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/platform"
)

var host = js.Global().Get("podhost")

func main() {
	events := newHistory()
	host.Call("watch", js.FuncOf(func(_ js.Value, a []js.Value) any {
		events.add(a[0].String())
		return nil
	}))
	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", func(http.ResponseWriter, *http.Request) {})
	mux.HandleFunc("GET /events", events.follow)
	mux.HandleFunc("POST /pods", func(w http.ResponseWriter, r *http.Request) {
		spec, _ := io.ReadAll(r.Body)
		if err := await(host.Call("create", string(spec))); err != "" {
			http.Error(w, err, http.StatusConflict)
		}
	})
	mux.HandleFunc("DELETE /pods/{name}", func(_ http.ResponseWriter, r *http.Request) { host.Call("kill", r.PathValue("name")) })
	mux.HandleFunc("POST /pods/{name}/stop", func(w http.ResponseWriter, r *http.Request) {
		grace, err := time.ParseDuration(r.URL.Query().Get("grace"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		host.Call("stop", r.PathValue("name"), grace.Milliseconds())
	})
	mux.HandleFunc("PUT /endpoints/{service}", func(w http.ResponseWriter, r *http.Request) {
		var pods []string
		if err := json.NewDecoder(r.Body).Decode(&pods); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		text, _ := json.Marshal(pods)
		host.Call("endpoints", r.PathValue("service"), string(text))
	})
	ln, err := platform.Listen(platform.PortHTTP)
	if err != nil {
		log.Fatal(err)
	}
	log.Fatal(http.Serve(ln, mux))
}

// await returns the message of a rejected promise, or nothing.
func await(promise js.Value) string {
	done := make(chan string, 1)
	ok := js.FuncOf(func(js.Value, []js.Value) any { done <- ""; return nil })
	fail := js.FuncOf(func(_ js.Value, a []js.Value) any { done <- a[0].Get("message").String(); return nil })
	defer ok.Release()
	defer fail.Release()
	promise.Call("then", ok, fail)
	return <-done
}

type history struct {
	mu    sync.Mutex
	cond  *sync.Cond
	lines []string
}

func newHistory() *history {
	h := &history{}
	h.cond = sync.NewCond(&h.mu)
	return h
}

func (h *history) add(line string) {
	h.mu.Lock()
	h.lines = append(h.lines, line)
	h.mu.Unlock()
	h.cond.Broadcast()
}

// follow streams the history and then every new event, until the client leaves.
func (h *history) follow(w http.ResponseWriter, r *http.Request) {
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-r.Context().Done():
			h.cond.Broadcast()
		case <-stop:
		}
	}()
	for next := 0; r.Context().Err() == nil; next++ {
		h.mu.Lock()
		for next == len(h.lines) && r.Context().Err() == nil {
			h.cond.Wait()
		}
		if next == len(h.lines) {
			h.mu.Unlock()
			return
		}
		line := h.lines[next]
		h.mu.Unlock()
		if _, err := io.WriteString(w, line+"\n"); err != nil {
			return
		}
		_ = http.NewResponseController(w).Flush()
	}
}
