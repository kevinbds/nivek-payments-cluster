package controlplane

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/controller"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/store"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
)

const base = "../../deploy/base"

// The manifests of the system must be accepted, refer only to things that
// exist, and fit the default budget.
func TestBaseManifests(t *testing.T) {
	state, err := store.Open("")
	if err != nil {
		t.Fatal(err)
	}
	c := controller.New(state, nil, controller.Config{})
	if err := applyFiles(c, base); err != nil {
		t.Fatal(err)
	}
	contracts, err := os.ReadFile("../../docs/contracts.md")
	if err != nil {
		t.Fatal(err)
	}
	state.View(func(tables *store.Tables) {
		// Every pod in the table of processes, except the one that starts them.
		_, table, _ := strings.Cut(string(contracts), "## Processes")
		table, _, _ = strings.Cut(table, "\n## ")
		rows := regexp.MustCompile("(?m)^\\| `([a-z-]+)` ").FindAllStringSubmatch(table, -1)
		if len(rows) < 10 {
			t.Fatalf("found only %d processes in the contracts", len(rows))
		}
		for _, row := range rows {
			if d := tables.Deployments.Get(row[1]); d == nil && row[1] != "control-plane" {
				t.Errorf("no Deployment for %s", row[1])
			}
		}

		reachable := map[string]bool{}
		for _, s := range tables.Services.List() {
			for _, d := range tables.Deployments.List() {
				if manifest.Matches(s.Service.Spec.Selector, d.Spec.Template.Metadata.Labels) {
					for _, p := range s.Service.Spec.Ports {
						if !slices.ContainsFunc(d.Spec.Template.Container().Ports, func(c manifest.ContainerPort) bool { return c.ContainerPort == p.Port }) {
							t.Errorf("Service %s sends port %d to %s, which does not declare it", s.Service.Metadata.Name, p.Port, d.Metadata.Name)
						}
						reachable[s.Service.Metadata.Name+":"+p.TargetPort.String()] = true
					}
				}
			}
		}
		address := regexp.MustCompile(`//(?:[a-z]+@)?([a-z-]+:\d+)`)
		check := func(where, value string) {
			if m := address.FindStringSubmatch(value); m != nil && !reachable[m[1]] {
				t.Errorf("%s: nothing listens on %s", where, m[1])
			}
		}
		for _, m := range tables.ConfigMaps.List() {
			for k, v := range m.Data {
				check(m.Metadata.Name+"/"+k, v)
			}
		}

		claims := map[string]string{}
		var budget, always, most, surge int64
		for _, d := range tables.Deployments.List() {
			name, pod := d.Metadata.Name, &d.Spec.Template
			container := pod.Container()
			for _, e := range container.Env {
				check(name+"/"+e.Name, e.Value)
			}
			for _, from := range container.EnvFrom {
				if tables.ConfigMaps.Get(from.ConfigMapRef.Name) == nil {
					t.Errorf("%s: no ConfigMap %s", name, from.ConfigMapRef.Name)
				}
			}
			if container.LivenessProbe == nil || container.ReadinessProbe == nil || container.StartupProbe == nil {
				t.Errorf("%s needs the three probes", name)
			}
			if claim := pod.Claim(); claim != "" {
				if tables.Claims.Get(claim) == nil {
					t.Errorf("%s: no PersistentVolumeClaim %s", name, claim)
				}
				if other := claims[claim]; other != "" {
					t.Errorf("%s and %s share %s", name, other, claim)
				}
				claims[claim] = name
				if d.Spec.Strategy.Type != "Recreate" {
					t.Errorf("%s: two pods cannot have %s during a rollout", name, claim)
				}
			}
			limit := container.Resources.Limits.Memory.Value()
			least, highest := int64(d.Replicas()), int64(d.Replicas())
			if d.ScaleToZero() {
				least, highest = 1, 1 // as when somebody asked for it
			}
			if a := tables.Autoscalers.Get(name); a != nil {
				least, highest = int64(*a.Spec.MinReplicas), int64(a.Spec.MaxReplicas)
			}
			always, most = always+least*limit, most+highest*limit
			if d.Spec.Strategy.Type != "Recreate" {
				surge = max(surge, limit)
			}
		}
		budget = c.Config.MemoryBudget
		if always+surge > budget {
			t.Errorf("a rollout with every service on needs %d MiB, the budget is %d MiB", (always+surge)>>20, budget>>20)
		}
		if most > budget {
			t.Errorf("every autoscaler at its maximum needs %d MiB, the budget is %d MiB", most>>20, budget>>20)
		}
		t.Logf("limits: %d MiB at the minimum, %d MiB at the maximum, largest surge %d MiB, budget %d MiB", always>>20, most>>20, surge>>20, budget>>20)

		for _, a := range tables.Autoscalers.List() {
			name := a.Spec.ScaleTargetRef.Name
			if tables.Deployments.Get(name) == nil {
				t.Errorf("HorizontalPodAutoscaler %s: no Deployment %s", a.Metadata.Name, name)
			}
			// contracts.md says which subject each consumer reads.
			labels := a.Spec.Metrics[0].External.Metric.Selector.MatchLabels
			row := regexp.MustCompile("(?m)^\\| `([a-z.]+)`.*\\(`" + labels["consumer"] + "`\\)").FindSubmatch(contracts)
			if row == nil {
				t.Errorf("%s: contracts.md has no consumer %s", a.Metadata.Name, labels["consumer"])
				continue
			}
			for _, s := range natsx.Streams {
				if slices.ContainsFunc(s.Subjects, func(p string) bool {
					return p == string(row[1]) || strings.HasSuffix(p, ">") && strings.HasPrefix(string(row[1]), p[:len(p)-1])
				}) && s.Name != labels["stream"] {
					t.Errorf("%s: %s is in stream %s, not in %s", a.Metadata.Name, row[1], s.Name, labels["stream"])
				}
			}
		}
	})
}

func TestSameObjectInTwoFiles(t *testing.T) {
	dir := t.TempDir()
	for file, level := range map[string]string{"a.yaml": "debug", "b.yaml": "info"} {
		text := "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: shared}\ndata: {LEVEL: " + level + "}\n"
		if err := os.WriteFile(filepath.Join(dir, file), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	state, err := store.Open("")
	if err != nil {
		t.Fatal(err)
	}
	err = applyFiles(controller.New(state, nil, controller.Config{}), dir)
	if want := filepath.Join(dir, "b.yaml") + ": ConfigMap/shared is already declared in " + filepath.Join(dir, "a.yaml"); err == nil || err.Error() != want {
		t.Errorf("got %v, want %s", err, want)
	}
}

// A file that is not in the list would be missing on a real Kubernetes.
func TestKustomizationListsEveryFile(t *testing.T) {
	b, err := os.ReadFile("../../deploy/kustomization.yaml")
	if err != nil {
		t.Fatal(err)
	}
	files, _ := filepath.Glob(base + "/*.yaml")
	for _, f := range files {
		if !strings.Contains(string(b), "\n  - base/"+filepath.Base(f)+"\n") {
			t.Errorf("kustomization.yaml does not have %s", filepath.Base(f))
		}
	}
}

// The page sends all files as one text.
func TestBaseManifestsAsOneDocument(t *testing.T) {
	files, _ := filepath.Glob(base + "/*.yaml")
	var all []string
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, string(b))
	}
	objects, err := manifest.Parse([]byte(strings.Join(all, "\n---\n")))
	if err != nil {
		t.Fatal(err)
	}
	if len(objects) < 2*len(files)-4 {
		t.Errorf("%d objects in %d files", len(objects), len(files))
	}
}
