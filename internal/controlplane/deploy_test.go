package controlplane

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/controller"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/store"
	"github.com/kevinbds/nivek-payments-cluster/internal/natsx"
	"go.yaml.in/yaml/v3"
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
			for _, v := range pod.Egress() {
				if !reachable[v] {
					t.Errorf("%s: nothing listens on %s", name, v)
				}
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

// kubernetes returns the objects that kubectl apply -k creates. It knows only the
// patches that the kustomization has: add and replace of JSON Patch.
func kubernetes(t *testing.T) []map[string]any {
	t.Helper()
	const dir = "../../deploy/"
	read := func(file string) *yaml.Decoder {
		b, err := os.ReadFile(dir + file)
		if err != nil {
			t.Fatal(err)
		}
		return yaml.NewDecoder(bytes.NewReader(b))
	}
	var k struct {
		Resources []string
		Patches   []struct {
			Target struct{ Kind, Name string }
			Patch  string
		}
	}
	if err := read("kustomization.yaml").Decode(&k); err != nil {
		t.Fatal(err)
	}
	var objects []map[string]any
	for _, file := range k.Resources {
		for d := read(file); ; {
			var o map[string]any
			if err := d.Decode(&o); err == io.EOF {
				break
			} else if err != nil {
				t.Fatalf("%s: %v", file, err)
			}
			objects = append(objects, o)
		}
	}
	for _, p := range k.Patches {
		name := regexp.MustCompile("^(?:" + p.Target.Name + ")$")
		found := false
		for _, o := range objects {
			if o["kind"] != p.Target.Kind || p.Target.Name != "" && !name.MatchString(at(o, "metadata", "name").(string)) {
				continue
			}
			found = true
			var operations []struct {
				Op, Path string
				Value    any
			}
			if err := yaml.Unmarshal([]byte(p.Patch), &operations); err != nil {
				t.Fatal(err)
			}
			for _, x := range operations {
				keys := strings.Split(x.Path[1:], "/")
				last := len(keys) - 1
				parent := at(o, keys[:last]...)
				if list, ok := parent.([]any); ok && x.Op == "add" && keys[last] == "-" {
					at(o, keys[:last-1]...).(map[string]any)[keys[last-1]] = append(list, x.Value)
					continue
				}
				fields, ok := parent.(map[string]any)
				// An add would also replace what is there, without a word.
				if _, exists := fields[keys[last]]; !ok || exists != (x.Op == "replace") {
					t.Fatalf("%s %s does not fit %v", x.Op, x.Path, at(o, "metadata", "name"))
				}
				fields[keys[last]] = x.Value
			}
		}
		if !found {
			t.Errorf("no object for the patch of %+v", p.Target)
		}
	}
	return objects
}

// at returns nil when there is nothing at the path.
func at(node any, path ...string) any {
	for _, key := range path {
		switch n := node.(type) {
		case map[string]any:
			node = n[key]
		case []any:
			i, err := strconv.Atoi(key)
			if err != nil || i >= len(n) {
				return nil
			}
			node = n[i]
		default:
			return nil
		}
	}
	return node
}

func TestDeploymentsOnKubernetes(t *testing.T) {
	objects := kubernetes(t)
	platform := objects[slices.IndexFunc(objects, func(o map[string]any) bool { return at(o, "metadata", "name") == "platform" })]
	for _, o := range objects {
		if o["kind"] != "Deployment" {
			continue
		}
		name, pod := at(o, "metadata", "name"), at(o, "spec", "template", "spec")
		container := at(pod, "containers", "0")
		if at(pod, "automountServiceAccountToken") != false || at(pod, "securityContext", "seccompProfile", "type") != "RuntimeDefault" ||
			at(container, "securityContext", "allowPrivilegeEscalation") != false {
			t.Errorf("%s has more rights than it needs", name)
		}

		var limit, soft int64
		text, _ := at(container, "resources", "limits", "memory").(string)
		if _, err := fmt.Sscanf(text, "%dMi", &limit); err != nil {
			t.Fatalf("%s: limit %q", name, text)
		}
		// 360 MiB of Node and DuckDB, 192 MiB of data and 64 MiB of cache.
		if name == "query" && limit < 616 {
			t.Errorf("%d MiB are not enough for query", limit)
		}
		image, ok := at(o, "spec", "template", "metadata", "annotations", manifest.AnnotationImage).(string)
		if !ok {
			image, _, _ = strings.Cut(at(container, "image").(string), ":")
		}
		if _, err := os.Stat("../../cmd/" + image); err != nil || name == "telemetry" {
			continue // not written in Go, or with a limit from its own configuration
		}
		text = ""
		if at(container, "envFrom", "0", "configMapRef", "name") == "platform" {
			text, _ = at(platform, "data", "GOMEMLIMIT").(string)
		}
		env, _ := at(container, "env").([]any)
		for _, e := range env {
			if at(e, "name") == "GOMEMLIMIT" {
				text = at(e, "value").(string)
			}
		}
		if _, err := fmt.Sscanf(text, "%dMiB", &soft); err != nil || soft != limit*8/10 {
			t.Errorf("%s: GOMEMLIMIT %q with a limit of %d MiB", name, text, limit)
		}
	}
}

// Whatever keeps data in a volume has no password.
func TestOnlyTheNamespaceReachesTheData(t *testing.T) {
	objects := kubernetes(t)
	i := slices.IndexFunc(objects, func(o map[string]any) bool {
		return o["kind"] == "NetworkPolicy" && at(o, "metadata", "name") == "data-stores"
	})
	if i < 0 {
		t.Fatal("no NetworkPolicy")
	}
	selected, _ := at(objects[i], "spec", "podSelector", "matchExpressions", "0", "values").([]any)
	var stores []any
	for _, o := range objects {
		if o["kind"] == "Deployment" && at(o, "spec", "template", "spec", "volumes") != nil {
			stores = append(stores, at(o, "spec", "template", "metadata", "labels", "app"))
		}
	}
	if len(stores) == 0 || !slices.Equal(selected, stores) {
		t.Errorf("the policy is for %v, the data is in %v", selected, stores)
	}
	want := []any{map[string]any{"from": []any{map[string]any{"podSelector": map[string]any{}}}}}
	if got := at(objects[i], "spec", "ingress"); !reflect.DeepEqual(got, want) {
		t.Errorf("it lets in %v", got)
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
