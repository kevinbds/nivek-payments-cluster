package models

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
)

// View is a model as GET /v1/models shows it.
type View struct {
	Name        string   `json:"name"`
	Description string   `json:"description"`
	Mode        string   `json:"materialized"` // merge or table
	Sources     []string `json:"sources"`
	SQL         string   `json:"sql"`
	Tests       []Test   `json:"tests"`
	Last        *Run     `json:"last"`    // the last run that had something to do
	Lineage     *Lineage `json:"lineage"` // null until the query pod has run once
}

// Views describes every model, in the order in which they are built.
func (r *Runner) Views() []View {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]View, len(r.Models))
	for i, m := range r.Models {
		out[i] = View{Name: m.Name, Description: m.Description, Mode: "table", Sources: m.Sources, SQL: m.SQL, Tests: m.Tests}
		if m.Merge {
			out[i].Mode = "merge"
		}
		if run, ok := r.last[m.Name]; ok {
			out[i].Last = &run
		}
		if l, ok := r.lineage[m.Name]; ok {
			out[i].Lineage = &l
		}
	}
	return out
}

// Register adds the routes. docs/contracts.md describes them.
func (r *Runner) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/models", func(w http.ResponseWriter, _ *http.Request) {
		answer(w, http.StatusOK, map[string]any{"models": r.Views()})
	})
	mux.HandleFunc("POST /v1/models/run", func(w http.ResponseWriter, req *http.Request) {
		var only []string
		if list := req.URL.Query().Get("only"); list != "" {
			only = strings.Split(list, ",")
		}
		for _, name := range only {
			if !slices.ContainsFunc(r.Models, func(m *Model) bool { return m.Name == name }) {
				problem(w, http.StatusNotFound, "not_found", "there is no model "+name)
				return
			}
		}
		runs, err := r.Run(req.Context(), req.URL.Query().Get("full") == "true", only)
		if err != nil {
			problem(w, http.StatusBadGateway, "object_store", err.Error())
			return
		}
		for _, run := range runs {
			if run.Outcome == Waiting {
				problem(w, http.StatusServiceUnavailable, "query_asleep", ErrAsleep.Error())
				return
			}
		}
		answer(w, http.StatusOK, map[string]any{"runs": runs})
	})
}

func answer(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func problem(w http.ResponseWriter, status int, code, message string) {
	answer(w, status, map[string]any{"error": map[string]string{"code": code, "message": message}})
}
