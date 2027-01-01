package manifest

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
)

const valid = `
# A comment alone is not an object.
---
apiVersion: v1
kind: ConfigMap
metadata: {name: shared}
data:
  NATS_URL: nats://nats:4222
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: data}
spec:
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 1Gi}}
---
apiVersion: v1
kind: Service
metadata: {name: api}
spec:
  selector: {app: api}
  ports:
    - {port: 8080, targetPort: http}
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: api}
spec:
  selector: {matchLabels: {app: api}}
  template:
    metadata: {labels: {app: api}}
    spec:
      containers:
        - name: api
          image: registry.example/team/payments-cluster:dev
          args: [payments-api]
          env: [{name: LEVEL, value: "1"}]
          envFrom: [{configMapRef: {name: shared}}]
          ports: [{name: http, containerPort: 8080}]
          resources: {limits: {memory: 64Mi}}
          readinessProbe: {httpGet: {path: /readyz, port: http}}
---
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata: {name: api}
spec:
  scaleTargetRef: {apiVersion: apps/v1, kind: Deployment, name: api}
  maxReplicas: 3
  metrics:
    - type: External
      external:
        metric: {name: nats_consumer_pending, selector: {matchLabels: {stream: PAYMENTS, consumer: api}}}
        target: {type: AverageValue, averageValue: "50"}
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: store}
spec:
  replicas: 1
  strategy: {type: Recreate}
  selector: {matchLabels: {app: store}}
  template:
    metadata: {labels: {app: store}}
    spec:
      containers:
        - name: store
          image: store:dev
          resources: {limits: {memory: 128Mi}}
          volumeMounts: [{name: data, mountPath: /data}]
      volumes: [{name: data, persistentVolumeClaim: {claimName: data}}]
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: guest}
spec:
  selector: {matchLabels: {app: guest}}
  template:
    metadata: {labels: {app: guest}, annotations: {cluster.browser/egress: "nats:4222 telemetry:4318"}}
    spec:
      nodeSelector: {kubernetes.io/hostname: phone}
      affinity:
        nodeAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
            - weight: 100
              preference: {matchExpressions: [{key: kind, operator: In, values: [phone]}]}
      tolerations:
        - {key: cluster.browser/guest, operator: Exists}
        - {key: team, value: risk, effect: NoExecute, tolerationSeconds: 2}
      containers: [{name: guest, image: guest, resources: {limits: {memory: 32Mi}}}]
`

func TestDefaultsAreTheOnesOfKubernetes(t *testing.T) {
	objects, err := Parse([]byte(valid))
	if err != nil {
		t.Fatal(err)
	}
	if len(objects) != 7 {
		t.Fatalf("got %d objects", len(objects))
	}
	d := objects[3].Value.(*Deployment)
	if d.Spec.Replicas != nil {
		t.Error("replicas must stay unset: an autoscaler may own it")
	}
	if *d.Spec.ProgressDeadlineSeconds != 600 || *d.Spec.RevisionHistoryLimit != 10 || *d.Spec.Template.Spec.TerminationGracePeriodSeconds != 30 {
		t.Errorf("deployment defaults: %+v", d.Spec)
	}
	r := d.Spec.Strategy.RollingUpdate
	if r.MaxSurge.Of(3, true) != 1 || r.MaxUnavailable.Of(3, false) != 0 {
		t.Errorf("25%% of 3 must be one more and none less, got %v and %v", r.MaxSurge.Of(3, true), r.MaxUnavailable.Of(3, false))
	}
	c := d.Spec.Template.Container()
	if p := c.ReadinessProbe; p.PeriodSeconds != 10 || p.TimeoutSeconds != 1 || p.FailureThreshold != 3 || p.SuccessThreshold != 1 {
		t.Errorf("probe defaults: %+v", p)
	}
	if c.Resources.Requests.Memory.Value() != 64<<20 {
		t.Error("the request must default to the limit")
	}
	if got := d.Spec.Template.Image(); got != "payments-cluster" {
		t.Errorf("image %q", got)
	}
	h := objects[4].Value.(*Autoscaler)
	if *h.Spec.Behavior.ScaleDown.StabilizationWindowSeconds != 300 || *h.Spec.Behavior.ScaleUp.StabilizationWindowSeconds != 0 || len(h.Spec.Behavior.ScaleUp.Policies) != 2 {
		t.Errorf("behavior defaults: %+v", h.Spec.Behavior)
	}
}

func TestJSONRoundTrip(t *testing.T) {
	objects, err := Parse([]byte(valid))
	if err != nil {
		t.Fatal(err)
	}
	first, err := json.Marshal(objects[3].Value)
	if err != nil {
		t.Fatal(err)
	}
	var back Deployment
	if err := json.Unmarshal(first, &back); err != nil {
		t.Fatal(err)
	}
	second, _ := json.Marshal(back)
	if string(first) != string(second) {
		t.Errorf("state on disk would change the revision:\n%s\n%s", first, second)
	}
}

func TestPlacement(t *testing.T) {
	objects, err := Parse([]byte(valid))
	if err != nil {
		t.Fatal(err)
	}
	guest, api := objects[6].Value.(*Deployment).Spec.Template, objects[3].Value.(*Deployment).Spec.Template
	if got := guest.Egress(); !slices.Equal(got, []string{"nats:4222", "telemetry:4318"}) || api.Egress() != nil {
		t.Errorf("egress %q and %q", got, api.Egress())
	}
	if got := guest.Spec.Preference(map[string]string{"kind": "phone"}); got != 100 || guest.Spec.Preference(nil) != 0 {
		t.Errorf("preference %d", got)
	}
	taints := []Taint{{Key: TaintGuest, Effect: NoSchedule}, {Key: "team", Value: "risk", Effect: NoExecute}}
	if got := guest.Spec.Untolerated(taints); got != nil {
		t.Errorf("does not tolerate %v", got)
	}
	taints[1].Value = "fraud"
	if got := guest.Spec.Untolerated(taints); got == nil || got.Key != "team" {
		t.Errorf("untolerated %v", got)
	}
	labels := map[string]string{"a": "1"}
	for _, c := range []struct {
		e    NodeExpression
		want bool
	}{
		{NodeExpression{"a", OpIn, []string{"0", "1"}}, true}, {NodeExpression{"b", OpIn, []string{"1"}}, false},
		{NodeExpression{"a", OpNotIn, []string{"1"}}, false}, {NodeExpression{"b", OpNotIn, []string{"1"}}, true},
		{NodeExpression{"a", OpExists, nil}, true}, {NodeExpression{"b", OpExists, nil}, false},
		{NodeExpression{"a", OpDoesNotExist, nil}, false}, {NodeExpression{"b", OpDoesNotExist, nil}, true},
	} {
		if got := (&NodeTerm{[]NodeExpression{c.e}}).Matches(labels); got != c.want {
			t.Errorf("%v is %v", c.e, got)
		}
	}
}

// Each case edits the valid file and must fail in the right place.
func TestProblems(t *testing.T) {
	cases := map[string]struct{ old, new, object, path, message string }{
		"unsupported field":        {"      containers:\n        - name: api\n", "      initContainers: []\n      containers:\n        - name: api\n", "Deployment/api", "spec.template.spec.initContainers", "unknown or unsupported"},
		"typo":                     {"readinessProbe:", "readynessProbe:", "Deployment/api", "spec.template.spec.containers[0].readynessProbe", "unknown or unsupported"},
		"cpu limit":                {"limits: {memory: 64Mi}", "limits: {memory: 64Mi, cpu: 100m}", "Deployment/api", "spec.template.spec.containers[0].resources.limits.cpu", "unknown or unsupported"},
		"no memory limit":          {"resources: {limits: {memory: 64Mi}}", "resources: {}", "Deployment/api", "spec.template.spec.containers[0].resources.limits.memory", "is required"},
		"number in env":            {`value: "1"`, `value: 1`, "Deployment/api", "spec.template.spec.containers[0].env[0].value", "with quotes"},
		"YAML 1.1 boolean":         {`value: "1"`, `value: yes`, "Deployment/api", "spec.template.spec.containers[0].env[0].value", "with quotes"},
		"text in a number":         {"maxReplicas: 3", "maxReplicas: many", "HorizontalPodAutoscaler/api", "spec.maxReplicas", "whole number"},
		"selector mismatch":        {"selector: {matchLabels: {app: api}}", "selector: {matchLabels: {app: other}}", "Deployment/api", "spec.selector.matchLabels", "labels of the template"},
		"port translation":         {"targetPort: http", "targetPort: 9090", "Service/api", "spec.ports[0].targetPort", "equal to port"},
		"unknown metric":           {"name: nats_consumer_pending", "name: cpu", "HorizontalPodAutoscaler/api", "spec.metrics[0].external.metric.name", "only nats_consumer_pending"},
		"unknown probe port":       {"port: http}}", "port: web}}", "Deployment/api", "spec.template.spec.containers[0].readinessProbe.httpGet.port", "not the name of a port"},
		"browser annotation typo":  {"metadata: {name: api}\nspec:\n  selector: {matchLabels", "metadata: {name: api, annotations: {cluster.browser/scale-zero: \"true\"}}\nspec:\n  selector: {matchLabels", "Deployment/api", `metadata.annotations["cluster.browser/scale-zero"]`, "unknown annotation"},
		"repeated field":           {"  maxReplicas: 3", "  maxReplicas: 3\n  maxReplicas: 4", "HorizontalPodAutoscaler/api", "spec.maxReplicas", "repeated"},
		"kind outside the subset":  {"kind: ConfigMap", "kind: Secret", "", "kind", "not supported"},
		"wrong version":            {"apiVersion: apps/v1\nkind: Deployment\nmetadata: {name: api}", "apiVersion: extensions/v1beta1\nkind: Deployment\nmetadata: {name: api}", "Deployment/api", "apiVersion", "must be apps/v1"},
		"name too long for a pod":  {"metadata: {name: api}\nspec:\n  selector: {matchLabels", "metadata: {name: " + strings.Repeat("a", 47) + "}\nspec:\n  selector: {matchLabels", "Deployment/" + strings.Repeat("a", 47), "metadata.name", "at most 46"},
		"two writers":              {"  replicas: 1", "  replicas: 2", "Deployment/store", "spec.replicas", "must be 1 with a persistentVolumeClaim: a volume has one writer"},
		"no pod for a volume":      {"  replicas: 1", "  replicas: 0", "Deployment/store", "spec.replicas", "must be 1 with a persistentVolumeClaim"},
		"two writers in a rollout": {"  strategy: {type: Recreate}", "  strategy: {type: RollingUpdate, rollingUpdate: {maxSurge: 0, maxUnavailable: 1}}", "Deployment/store", "spec.strategy.type", "must be Recreate with a persistentVolumeClaim"},
		"reserved name":            {"kind: Service\nmetadata: {name: api}", "kind: Service\nmetadata: {name: control-plane}", "Service/control-plane", "metadata.name", "reserved"},
		"image outside its folder": {"metadata: {labels: {app: store}}", "metadata: {labels: {app: store}, annotations: {cluster.browser/image: ../../bin/sh}}", "Deployment/store", `spec.template.metadata.annotations["cluster.browser/image"]`, "must be a name"},
		"image without a name":     {"image: store:dev", "image: registry.example/..", "Deployment/store", "spec.template.spec.containers[0].image", "the last part must be a name"},
		"service of a number":      {"kind: Service\nmetadata: {name: api}", "kind: Service\nmetadata: {name: 1web}", "Service/1web", "metadata.name", "start with a letter"},
		"label with a space":       {"kind: Service\nmetadata: {name: api}", "kind: Service\nmetadata: {name: api, labels: {bad key: a}}", "Service/api", "metadata.labels.bad key", "the name of a label"},
		"prefix that is no domain": {"kind: Service\nmetadata: {name: api}", "kind: Service\nmetadata: {name: api, labels: {Example/team: a}}", "Service/api", `metadata.labels["Example/team"]`, "the name of a label"},
		"value with a space":       {"metadata: {labels: {app: store}}", "metadata: {labels: {app: store, team: a b}}", "Deployment/store", "spec.template.metadata.labels.team", "the value of a label"},
		"selector of a Service":    {"selector: {app: api}", "selector: {app: api!}", "Service/api", "spec.selector.app", "the value of a label"},
		"name of a service port":   {"{port: 8080, targetPort: http}", "{port: 8080, targetPort: http, name: Web}", "Service/api", "spec.ports[0].name", "at most 63 lowercase"},
		"name of a target port":    {"targetPort: http", "targetPort: HTTP", "Service/api", "spec.ports[0].targetPort", "at most 15 lowercase"},
		"name of a pod port":       {"{name: http, containerPort: 8080}", "{name: http, containerPort: 8080}, {name: longer-than-that, containerPort: 1}", "Deployment/api", "spec.template.spec.containers[0].ports[1].name", "at most 15 lowercase"},
		"port name without letter": {"{name: http, containerPort: 8080}", "{name: http, containerPort: 8080}, {name: \"80\", containerPort: 1}", "Deployment/api", "spec.template.spec.containers[0].ports[1].name", "at least one letter"},
		"required affinity":        {"preferredDuringSchedulingIgnoredDuringExecution:", "requiredDuringSchedulingIgnoredDuringExecution:", "Deployment/guest", "spec.template.spec.affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution", "unknown or unsupported"},
		"weight of a preference":   {"weight: 100", "weight: 101", "Deployment/guest", "spec.template.spec.affinity.nodeAffinity.preferredDuringSchedulingIgnoredDuringExecution[0].weight", "from 1 to 100"},
		"operator of a preference": {"operator: In,", "operator: Gt,", "Deployment/guest", "spec.template.spec.affinity.nodeAffinity.preferredDuringSchedulingIgnoredDuringExecution[0].preference.matchExpressions[0].operator", "must be In"},
		"expression without value": {"values: [phone]", "values: []", "Deployment/guest", "spec.template.spec.affinity.nodeAffinity.preferredDuringSchedulingIgnoredDuringExecution[0].preference.matchExpressions[0].values", "is required"},
		"key of a toleration":      {"key: team,", "key: my team,", "Deployment/guest", "spec.template.spec.tolerations[1].key", "the name of a label"},
		"effect of a toleration":   {"effect: NoExecute,", "effect: Sometimes,", "Deployment/guest", "spec.template.spec.tolerations[1].tolerationSeconds", "only has effect"},
		"seconds without effect":   {"{key: cluster.browser/guest, operator: Exists}", "{key: cluster.browser/guest, operator: Exists, tolerationSeconds: 1}", "Deployment/guest", "spec.template.spec.tolerations[0].tolerationSeconds", "only has effect"},
		"egress to no service":     {"nats:4222 telemetry:4318", "nats", "Deployment/guest", `spec.template.metadata.annotations["cluster.browser/egress"]`, "not a service and a port"},
		"name of a node":           {"nodeSelector: {", "nodeName: phone\n      nodeSelector: {", "Deployment/guest", "spec.template.spec.nodeName", "unknown or unsupported"},
		"two kinds":                {"kind: ConfigMap", "kind: ConfigMap\nkind: Service", "ConfigMap/shared", "kind", "repeated"},
		"volume mounted elsewhere": {"volumeMounts: [{name: data", "volumeMounts: [{name: cache", "Deployment/store", "spec.template.spec.containers[0].volumeMounts[0].name", "name of a volume"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if strings.Count(valid, c.old) != 1 {
				t.Fatalf("%q must appear once in the base file", c.old)
			}
			file := strings.Replace(valid, c.old, c.new, 1)
			_, err := Parse([]byte(file))
			var problems Problems
			if !errors.As(err, &problems) {
				t.Fatalf("want problems, got %v", err)
			}
			p := problems[len(problems)-1]
			if p.Object != c.object || p.Path != c.path || !strings.Contains(p.Message, c.message) {
				t.Fatalf("got %v", err)
			}
			// The line must be the one a person would look at.
			field := strings.Trim(p.Path[strings.LastIndexAny(p.Path, ".[")+1:], `"]0`)
			if line := strings.Split(file, "\n")[p.Line-1]; !strings.Contains(line, field) && !strings.Contains(line, "resources") {
				t.Errorf("line %d is %q, path %s", p.Line, line, p.Path)
			}
		})
	}
}

// Too many seconds would become a negative time, which means at once.
func TestLimits(t *testing.T) {
	const grace = "      terminationGracePeriodSeconds: "
	cases := map[string]struct{ old, new, most, tooMuch string }{
		"int32":        {"  maxReplicas: 3", "  behavior: {scaleUp: {policies: [{type: Pods, periodSeconds: 9, value: %}]}}\n  maxReplicas: 3", "2147483647", "2147483648"},
		"probe":        {"port: http}}", "port: http}, timeoutSeconds: %}", "2147483647", "2147483648"},
		"grace period": {"    spec:\n      containers:\n        - name: api\n", "    spec:\n" + grace + "%\n      containers:\n        - name: api\n", "2147483", "2147484"},
		"idle time":    {"kind: Deployment\nmetadata: {name: api}", "kind: Deployment\nmetadata: {name: api, annotations: {cluster.browser/scale-to-zero: \"true\", cluster.browser/idle-seconds: \"%\"}}", "2147483647", "2147483648"},
		"percentage":   {"  selector: {matchLabels: {app: api}}", "  strategy: {rollingUpdate: {maxSurge: %%}}\n  selector: {matchLabels: {app: api}}", "2147483647", "2147483648"},
		"label":        {"kind: Service\nmetadata: {name: api}", "kind: Service\nmetadata: {name: api, labels: {app.kubernetes.io/name: %, empty: \"\"}}", strings.Repeat("a", 63), strings.Repeat("a", 64)},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if strings.Count(valid, c.old) != 1 {
				t.Fatalf("%q must appear once in the base file", c.old)
			}
			with := func(n string) error {
				_, err := Parse([]byte(strings.Replace(valid, c.old, strings.Replace(c.new, "%", n, 1), 1)))
				return err
			}
			if err := with(c.most); err != nil {
				t.Errorf("%s: %v", c.most, err)
			}
			var problems Problems
			if err := with(c.tooMuch); !errors.As(err, &problems) || len(problems) != 1 {
				t.Errorf("%s: %v", c.tooMuch, err)
			}
		})
	}
}

func TestEveryProblemIsReportedAtOnce(t *testing.T) {
	file := strings.NewReplacer("targetPort: http", "targetPort: 1", "maxReplicas: 3", "maxReplicas: 0").Replace(valid)
	_, err := Parse([]byte(file))
	var problems Problems
	if !errors.As(err, &problems) || len(problems) != 2 {
		t.Fatalf("want two problems, got %v", err)
	}
	if problems[0].Document != 3 || problems[1].Document != 5 {
		t.Errorf("documents %d and %d", problems[0].Document, problems[1].Document)
	}
}

func TestDuplicateObject(t *testing.T) {
	_, err := Parse([]byte("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: a}\n---\napiVersion: v1\nkind: ConfigMap\nmetadata: {name: a}\n"))
	if err == nil || !strings.Contains(err.Error(), "document 2 (ConfigMap/a), line 7: metadata.name: already declared in document 1") {
		t.Fatalf("got %v", err)
	}
}

func TestQuantity(t *testing.T) {
	for in, want := range map[string]int64{"64Mi": 64 << 20, "1.5Gi": 3 << 29, "128M": 128e6, "1000": 1000, "500m": 1, "0.1": 1} {
		q, err := ParseQuantity(in)
		if err != nil || q.Value() != want {
			t.Errorf("%s: got %d, %v", in, q.Value(), err)
		}
	}
	for _, in := range []string{"", "Mi", "64MB", "-1", "1e3x", "1.2.3", "99999999999Ti"} {
		if _, err := ParseQuantity(in); err == nil {
			t.Errorf("%q must not parse", in)
		}
	}
}
