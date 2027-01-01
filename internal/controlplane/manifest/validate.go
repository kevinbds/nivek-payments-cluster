package manifest

import (
	"math"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

var (
	dnsLabel  = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)
	envName   = regexp.MustCompile(`^[-._a-zA-Z][-._a-zA-Z0-9]*$`)
	imageName = regexp.MustCompile(`^[a-z0-9]+([-._]+[a-z0-9]+)*$`)
	// Names of the Kubernetes API: of a label, of the prefix it may have, and of
	// a port of a container.
	qualified = regexp.MustCompile(`^[a-zA-Z0-9]([-._a-zA-Z0-9]{0,61}[a-zA-Z0-9])?$`)
	subdomain = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`)
	portName  = regexp.MustCompile(`^([a-z0-9]+-)*[a-z0-9]+$`)
	address   = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?:[1-9][0-9]{0,4}$`)
)

// maxGrace is the longest timer of a browser, 2^31-1 milliseconds. A longer one
// fires at once, which would kill the pod.
const maxGrace = 2147483

const imageRule = "must be a name of lowercase letters and digits, with '-', '.' or '_' only between them"

// A pod is called <deployment>-<10 of the revision>-<5 random> and must still
// be a DNS label of at most 63 characters.
const maxDeploymentName = 63 - 17

// OneWriter is the reason for the limits of a Deployment with a volume.
const OneWriter = "a volume has one writer"

// MaxReplicas stops a typing mistake from filling the state with pods that
// could never fit.
const MaxReplicas = 100

// check fills in the defaults of the Kubernetes API and validates one object.
func check(d *decoder, v any) {
	switch o := v.(type) {
	case *ConfigMap:
		d.metadata(o.Metadata, 63)
		for k := range o.Data {
			if !envName.MatchString(k) {
				d.fail(join("data", k), "is not a valid name for an environment variable")
			}
		}
	case *Claim:
		d.metadata(o.Metadata, 63)
		d.reserved(o.Metadata.Name)
		d.claim(&o.Spec)
	case *Service:
		d.metadata(o.Metadata, 63)
		d.reserved(o.Metadata.Name)
		if n := o.Metadata.Name; n != "" && n[0] >= '0' && n[0] <= '9' {
			d.fail("metadata.name", "must start with a letter: many versions of Kubernetes refuse a Service that does not")
		}
		d.service(&o.Spec)
	case *Deployment:
		d.metadata(o.Metadata, maxDeploymentName)
		d.deployment(o)
	case *Autoscaler:
		d.metadata(o.Metadata, 63)
		d.autoscaler(&o.Spec)
	}
}

func (d *decoder) metadata(m Metadata, limit int) {
	switch {
	case m.Name == "":
		d.fail("metadata.name", "is required")
	case len(m.Name) > limit || !dnsLabel.MatchString(m.Name):
		d.fail("metadata.name", "must have only lowercase letters, digits and '-', start and end with a letter or digit, and be at most %d characters", limit)
	}
	d.labels("metadata.labels", m.Labels)
}

// labels also checks selectors.
func (d *decoder) labels(path string, m map[string]string) {
	for k, v := range m {
		d.labelName(join(path, k), k)
		d.labelValue(join(path, k), v)
	}
}

func (d *decoder) labelName(path, k string) {
	prefix, name, prefixed := strings.Cut(k, "/")
	if !prefixed {
		name = k
	}
	if !qualified.MatchString(name) || prefixed && (len(prefix) > 253 || !subdomain.MatchString(prefix)) {
		d.fail(path, "the name of a label must have at most 63 letters, digits, '-', '_' and '.', start and end with a letter or digit, and only have a DNS name and '/' before that")
	}
}

func (d *decoder) labelValue(path, v string) {
	if v != "" && !qualified.MatchString(v) {
		d.fail(path, "the value of a label must have at most 63 letters, digits, '-', '_' and '.', and start and end with a letter or digit")
	}
}

func (d *decoder) portName(path, name string) {
	if len(name) > 15 || !portName.MatchString(name) || strings.Trim(name, "-0123456789") == "" {
		d.fail(path, "must have at most 15 lowercase letters, digits and single '-', with at least one letter")
	}
}

// reserved protects the service and the volume of the control plane itself,
// which share their names with the ones declared here.
func (d *decoder) reserved(name string) {
	if name == "control-plane" {
		d.fail("metadata.name", "is reserved for the control plane")
	}
}

// annotations refuses a cluster.browser annotation that nobody reads: a typo
// there would be ignored in silence.
func (d *decoder) annotations(path string, m map[string]string, known ...string) {
	for k := range m {
		if strings.HasPrefix(k, annotationPrefix) && !slices.Contains(known, k) {
			d.fail(join(path, k), "unknown annotation here")
		}
	}
}

func (d *decoder) claim(s *ClaimSpec) {
	if !slices.Equal(s.AccessModes, []string{"ReadWriteOnce"}) {
		d.fail("spec.accessModes", "must be [ReadWriteOnce]")
	}
	if s.Resources.Requests.Storage.Value() <= 0 {
		d.fail("spec.resources.requests.storage", "is required and must be positive")
	}
}

func (d *decoder) service(s *ServiceSpec) {
	fallback(&s.Type, "ClusterIP")
	if s.Type != "ClusterIP" {
		d.fail("spec.type", "only ClusterIP is supported")
	}
	if len(s.Selector) == 0 {
		d.fail("spec.selector", "is required")
	}
	d.labels("spec.selector", s.Selector)
	if len(s.Ports) == 0 {
		d.fail("spec.ports", "is required")
	}
	names, numbers := map[string]bool{}, map[int]bool{}
	for i := range s.Ports {
		p, path := &s.Ports[i], at("spec.ports", i)
		fallback(&p.Protocol, "TCP")
		d.protocol(path+".protocol", p.Protocol)
		d.port(path+".port", p.Port)
		if p.TargetPort.IsZero() {
			p.TargetPort = Int(p.Port)
		}
		if p.TargetPort.IsNumber() && p.TargetPort.Int != p.Port {
			d.fail(path+".targetPort", "must be equal to port: the pod network does not translate ports")
		}
		if !p.TargetPort.IsNumber() {
			d.portName(path+".targetPort", p.TargetPort.Str)
		}
		if len(s.Ports) > 1 && p.Name == "" {
			d.fail(path+".name", "is required when there is more than one port")
		}
		if p.Name != "" && (len(p.Name) > 63 || !dnsLabel.MatchString(p.Name)) {
			d.fail(path+".name", "must have at most 63 lowercase letters, digits and '-', and start and end with a letter or digit")
		}
		if names[p.Name] || numbers[p.Port] {
			d.fail(path, "repeats the name or the number of another port")
		}
		names[p.Name], numbers[p.Port] = true, true
	}
}

func (d *decoder) protocol(path, p string) {
	if p != "TCP" {
		d.fail(path, "only TCP is supported")
	}
}

func (d *decoder) port(path string, n int) {
	if n < 1 || n > 65535 {
		d.fail(path, "must be a port from 1 to 65535")
	}
}

func (d *decoder) notNegative(path string, n int) {
	if n < 0 {
		d.fail(path, "must not be negative")
	}
}

func fallback[T comparable](v *T, def T) {
	var zero T
	if *v == zero {
		*v = def
	}
}

func fallbackPtr[T any](v **T, def T) {
	if *v == nil {
		*v = &def
	}
}

func (d *decoder) deployment(o *Deployment) {
	d.annotations("metadata.annotations", o.Metadata.Annotations, AnnotationScaleToZero, AnnotationIdleSeconds)
	if v, ok := o.Metadata.Annotations[AnnotationScaleToZero]; ok && v != "true" && v != "false" {
		d.fail(join("metadata.annotations", AnnotationScaleToZero), `must be "true" or "false"`)
	}
	if v, ok := o.Metadata.Annotations[AnnotationIdleSeconds]; ok {
		if n, err := strconv.Atoi(v); err != nil || n < 1 {
			d.fail(join("metadata.annotations", AnnotationIdleSeconds), "must be a positive number of seconds")
		} else if n > math.MaxInt32 {
			d.fail(join("metadata.annotations", AnnotationIdleSeconds), "must be at most %d", math.MaxInt32)
		}
		if !o.ScaleToZero() {
			d.fail(join("metadata.annotations", AnnotationIdleSeconds), "only has effect with %s", AnnotationScaleToZero)
		}
	}
	s := &o.Spec
	if s.Replicas != nil && (*s.Replicas < 0 || *s.Replicas > MaxReplicas) {
		d.fail("spec.replicas", "must be from 0 to %d", MaxReplicas)
	}
	fallbackPtr(&s.RevisionHistoryLimit, 10)
	fallbackPtr(&s.ProgressDeadlineSeconds, 600)
	d.notNegative("spec.revisionHistoryLimit", *s.RevisionHistoryLimit)
	d.notNegative("spec.minReadySeconds", s.MinReadySeconds)
	if *s.ProgressDeadlineSeconds <= s.MinReadySeconds {
		d.fail("spec.progressDeadlineSeconds", "must be greater than minReadySeconds")
	}
	d.strategy(&s.Strategy)
	if len(s.Selector.MatchLabels) == 0 {
		d.fail("spec.selector.matchLabels", "is required")
	}
	if !Matches(s.Selector.MatchLabels, s.Template.Metadata.Labels) {
		d.fail("spec.selector.matchLabels", "must match the labels of the template")
	}
	d.labels("spec.selector.matchLabels", s.Selector.MatchLabels)
	d.labels("spec.template.metadata.labels", s.Template.Metadata.Labels)
	d.annotations("spec.template.metadata.annotations", s.Template.Metadata.Annotations, AnnotationImage, AnnotationEgress)
	if v := s.Template.Metadata.Annotations[AnnotationImage]; v != "" && !ValidImage(v) {
		d.fail(join("spec.template.metadata.annotations", AnnotationImage), imageRule)
	}
	for _, v := range s.Template.Egress() {
		if !address.MatchString(v) {
			d.fail(join("spec.template.metadata.annotations", AnnotationEgress), "%q is not a service and a port, such as nats:4222", v)
		}
	}
	d.podSpec(&s.Template.Spec)
	d.placement("spec.template.spec", &s.Template.Spec)

	// Two processes that write to one directory corrupt it, and a rollout that
	// waits for the new pod before it stops the old one would never end.
	if s.Template.Claim() == "" {
		return
	}
	if s.Replicas != nil && *s.Replicas != 1 {
		d.fail("spec.replicas", "must be 1 with a persistentVolumeClaim: %s", OneWriter)
	}
	if s.Strategy.Type != Recreate {
		d.fail("spec.strategy.type", "must be Recreate with a persistentVolumeClaim: %s", OneWriter)
	}
}

func (d *decoder) strategy(s *DeploymentStrategy) {
	fallback(&s.Type, RollingUpdate)
	switch s.Type {
	case Recreate:
		if s.RollingUpdate != nil {
			d.fail("spec.strategy.rollingUpdate", "is not allowed with type Recreate")
		}
	case RollingUpdate:
		fallbackPtr(&s.RollingUpdate, RollingUpdateLimit{})
		r := s.RollingUpdate
		zero := true
		for _, f := range []struct {
			name string
			v    *IntOrString
		}{{"maxSurge", &r.MaxSurge}, {"maxUnavailable", &r.MaxUnavailable}} {
			if f.v.IsZero() {
				*f.v = Str("25%")
			}
			if _, percent := f.v.percent(); !percent && (!f.v.IsNumber() || f.v.Int < 0) {
				d.fail("spec.strategy.rollingUpdate."+f.name, "must be a number or a percentage that is not negative")
			}
			zero = zero && f.v.Of(100, true) == 0
		}
		if zero {
			d.fail("spec.strategy.rollingUpdate", "maxSurge and maxUnavailable cannot both be zero")
		}
	default:
		d.fail("spec.strategy.type", "must be RollingUpdate or Recreate")
	}
}

func (d *decoder) podSpec(s *PodSpec) {
	const base = "spec.template.spec"
	fallback(&s.RestartPolicy, "Always")
	if s.RestartPolicy != "Always" {
		d.fail(base+".restartPolicy", "a Deployment only allows Always")
	}
	fallbackPtr(&s.TerminationGracePeriodSeconds, 30)
	d.notNegative(base+".terminationGracePeriodSeconds", *s.TerminationGracePeriodSeconds)
	if *s.TerminationGracePeriodSeconds > maxGrace {
		d.fail(base+".terminationGracePeriodSeconds", "must be at most %d: a browser has no longer timer", maxGrace)
	}
	if len(s.Containers) != 1 {
		d.fail(base+".containers", "must have exactly one container")
		return
	}
	d.container(base+".containers[0]", &s.Containers[0])

	// The pod host attaches one volume per pod.
	mounts := s.Containers[0].VolumeMounts
	if len(s.Volumes) > 1 {
		d.fail(base+".volumes[1]", "only one volume per pod is supported")
	}
	if len(mounts) != len(s.Volumes) {
		d.fail(base+".containers[0].volumeMounts", "the volume must be mounted exactly once")
		return
	}
	for i, v := range s.Volumes {
		if v.PersistentVolumeClaim == nil || v.PersistentVolumeClaim.ClaimName == "" {
			d.fail(at(base+".volumes", i), "persistentVolumeClaim.claimName is required")
		}
		if v.Name == "" || mounts[i].Name != v.Name {
			d.fail(at(base+".containers[0].volumeMounts", i)+".name", "must be the name of a volume of the pod")
		}
		if p := mounts[i].MountPath; !path.IsAbs(p) || path.Clean(p) != p || p == "/" {
			d.fail(at(base+".containers[0].volumeMounts", i)+".mountPath", "must be a clean absolute path other than /")
		}
	}
}

// placement is where the pods may run and where they would rather.
func (d *decoder) placement(base string, s *PodSpec) {
	d.labels(base+".nodeSelector", s.NodeSelector)
	if s.Affinity != nil && s.Affinity.NodeAffinity != nil {
		path := base + ".affinity.nodeAffinity.preferredDuringSchedulingIgnoredDuringExecution"
		for i, p := range s.Affinity.NodeAffinity.Preferred {
			if p.Weight < 1 || p.Weight > 100 {
				d.fail(at(path, i)+".weight", "must be from 1 to 100")
			}
			if len(p.Preference.MatchExpressions) == 0 {
				d.fail(at(path, i)+".preference.matchExpressions", "is required")
			}
			for j, e := range p.Preference.MatchExpressions {
				d.expression(at(at(path, i)+".preference.matchExpressions", j), e)
			}
		}
	}
	for i := range s.Tolerations {
		t, path := &s.Tolerations[i], at(base+".tolerations", i)
		fallback(&t.Operator, OpEqual)
		switch {
		case t.Operator != OpEqual && t.Operator != OpExists:
			d.fail(path+".operator", "must be Equal or Exists")
		case t.Operator == OpExists && t.Value != "":
			d.fail(path+".value", "must be empty with the operator Exists")
		case t.Operator == OpEqual && t.Key == "":
			d.fail(path+".operator", "must be Exists without a key")
		}
		if t.Key != "" {
			d.labelName(path+".key", t.Key)
		}
		d.labelValue(path+".value", t.Value)
		if t.Effect != "" && t.Effect != NoSchedule && t.Effect != NoExecute {
			d.fail(path+".effect", "must be NoSchedule or NoExecute")
		}
		if t.TolerationSeconds != nil && t.Effect != NoExecute {
			d.fail(path+".tolerationSeconds", "only has effect with NoExecute")
		}
	}
}

func (d *decoder) expression(path string, e NodeExpression) {
	d.labelName(path+".key", e.Key)
	switch e.Operator {
	case OpIn, OpNotIn:
		if len(e.Values) == 0 {
			d.fail(path+".values", "is required with the operator %s", e.Operator)
		}
	case OpExists, OpDoesNotExist:
		if len(e.Values) > 0 {
			d.fail(path+".values", "must be empty with the operator %s", e.Operator)
		}
	default:
		d.fail(path+".operator", "must be In, NotIn, Exists or DoesNotExist")
	}
}

func (d *decoder) container(base string, c *Container) {
	if !dnsLabel.MatchString(c.Name) {
		d.fail(base+".name", "is required and must have only lowercase letters, digits and '-'")
	}
	if c.Image == "" {
		d.fail(base+".image", "is required")
	} else if !ValidImage(lastName(c.Image)) {
		d.fail(base+".image", "the last part "+imageRule)
	}
	for i, e := range c.Env {
		path := at(base+".env", i)
		if !envName.MatchString(e.Name) {
			d.fail(path+".name", "%q is not a valid name for an environment variable", e.Name)
		}
		if e.ValueFrom != nil {
			if e.Value != "" {
				d.fail(path+".valueFrom", "cannot be used together with value")
			}
			if r := e.ValueFrom.ConfigMapKeyRef; r == nil || r.Name == "" || r.Key == "" {
				d.fail(path+".valueFrom", "configMapKeyRef with name and key is required")
			}
		}
	}
	for i, e := range c.EnvFrom {
		if e.ConfigMapRef == nil || e.ConfigMapRef.Name == "" {
			d.fail(at(base+".envFrom", i), "configMapRef.name is required")
		}
	}
	for i := range c.Ports {
		p, path := &c.Ports[i], at(base+".ports", i)
		fallback(&p.Protocol, "TCP")
		d.protocol(path+".protocol", p.Protocol)
		d.port(path+".containerPort", p.ContainerPort)
		if p.Name != "" {
			d.portName(path+".name", p.Name)
		}
	}
	limit, request := &c.Resources.Limits.Memory, &c.Resources.Requests.Memory
	if limit.Value() < 1<<20 {
		d.fail(base+".resources.limits.memory", "is required, at least 1Mi: the cluster has a memory budget")
	}
	if request.IsZero() {
		*request = *limit
	}
	if request.Milli() > limit.Milli() {
		d.fail(base+".resources.requests.memory", "must not be greater than the limit")
	}
	d.probe(base+".startupProbe", c, c.StartupProbe, true)
	d.probe(base+".livenessProbe", c, c.LivenessProbe, true)
	d.probe(base+".readinessProbe", c, c.ReadinessProbe, false)
}

func (d *decoder) probe(path string, c *Container, p *Probe, oneSuccess bool) {
	if p == nil {
		return
	}
	fallback(&p.PeriodSeconds, 10)
	fallback(&p.TimeoutSeconds, 1)
	fallback(&p.SuccessThreshold, 1)
	fallback(&p.FailureThreshold, 3)
	d.notNegative(path+".initialDelaySeconds", p.InitialDelaySeconds)
	for name, v := range map[string]int{"periodSeconds": p.PeriodSeconds, "timeoutSeconds": p.TimeoutSeconds, "successThreshold": p.SuccessThreshold, "failureThreshold": p.FailureThreshold} {
		if v < 1 {
			d.fail(path+"."+name, "must be at least 1")
		}
	}
	if oneSuccess && p.SuccessThreshold != 1 {
		d.fail(path+".successThreshold", "must be 1 here")
	}
	switch {
	case (p.HTTPGet == nil) == (p.TCPSocket == nil):
		d.fail(path, "needs exactly one of httpGet and tcpSocket")
	case p.HTTPGet != nil:
		fallback(&p.HTTPGet.Path, "/")
		if !strings.HasPrefix(p.HTTPGet.Path, "/") {
			d.fail(path+".httpGet.path", "must start with /")
		}
		d.probePort(path+".httpGet.port", c, p.HTTPGet.Port)
	default:
		d.probePort(path+".tcpSocket.port", c, p.TCPSocket.Port)
	}
}

func (d *decoder) probePort(path string, c *Container, v IntOrString) {
	n, ok := c.ResolvePort(v)
	if !ok {
		d.fail(path, "%q is not the name of a port of the container", v.String())
		return
	}
	d.port(path, n)
}

func (d *decoder) autoscaler(s *AutoscalerSpec) {
	fallbackPtr(&s.MinReplicas, 1)
	r := s.ScaleTargetRef
	if r.Kind != KindDeployment || r.Name == "" || (r.APIVersion != "" && r.APIVersion != "apps/v1") {
		d.fail("spec.scaleTargetRef", "must be an apps/v1 Deployment with a name")
	}
	if *s.MinReplicas < 1 {
		d.fail("spec.minReplicas", "must be at least 1; for zero use the annotation %s on the Deployment", AnnotationScaleToZero)
	}
	if s.MaxReplicas < *s.MinReplicas || s.MaxReplicas > MaxReplicas {
		d.fail("spec.maxReplicas", "is required, from minReplicas to %d", MaxReplicas)
	}
	if len(s.Metrics) != 1 || s.Metrics[0].Type != "External" || s.Metrics[0].External == nil {
		d.fail("spec.metrics", "must be exactly one metric of type External")
	} else {
		d.metric("spec.metrics[0].external", s.Metrics[0].External)
	}
	// Defaults of autoscaling/v2: grow at once, shrink after five minutes.
	fallbackPtr(&s.Behavior.ScaleUp, ScalingRules{})
	fallbackPtr(&s.Behavior.ScaleDown, ScalingRules{})
	d.scalingRules("spec.behavior.scaleUp", s.Behavior.ScaleUp, 0,
		ScalingPolicy{Type: PolicyPercent, Value: 100, PeriodSeconds: 15}, ScalingPolicy{Type: PolicyPods, Value: 4, PeriodSeconds: 15})
	d.scalingRules("spec.behavior.scaleDown", s.Behavior.ScaleDown, 300,
		ScalingPolicy{Type: PolicyPercent, Value: 100, PeriodSeconds: 15})
}

func (d *decoder) metric(path string, m *ExternalMetric) {
	if m.Metric.Name != MetricConsumerPending {
		d.fail(path+".metric.name", "only %s is supported", MetricConsumerPending)
	}
	l := m.Metric.Selector.MatchLabels
	if len(l) != 2 || l["stream"] == "" || l["consumer"] == "" {
		d.fail(path+".metric.selector.matchLabels", "must have exactly stream and consumer")
	}
	t := m.Target
	switch t.Type {
	case TargetAverageValue:
		if t.AverageValue.Milli() <= 0 || !t.Value.IsZero() {
			d.fail(path+".target", "type AverageValue needs a positive averageValue and no value")
		}
	case TargetValue:
		if t.Value.Milli() <= 0 || !t.AverageValue.IsZero() {
			d.fail(path+".target", "type Value needs a positive value and no averageValue")
		}
	default:
		d.fail(path+".target.type", "must be AverageValue or Value")
	}
}

func (d *decoder) scalingRules(path string, r *ScalingRules, window int, policies ...ScalingPolicy) {
	fallbackPtr(&r.StabilizationWindowSeconds, window)
	fallback(&r.SelectPolicy, SelectMax)
	if r.Policies == nil {
		r.Policies = policies
	}
	if w := *r.StabilizationWindowSeconds; w < 0 || w > 3600 {
		d.fail(path+".stabilizationWindowSeconds", "must be from 0 to 3600")
	}
	if !slices.Contains([]string{SelectMax, SelectMin, SelectDisabled}, r.SelectPolicy) {
		d.fail(path+".selectPolicy", "must be Max, Min or Disabled")
	}
	if len(r.Policies) == 0 {
		d.fail(path+".policies", "must have at least one policy")
	}
	for i, p := range r.Policies {
		if (p.Type != PolicyPods && p.Type != PolicyPercent) || p.Value < 1 || p.PeriodSeconds < 1 || p.PeriodSeconds > 1800 {
			d.fail(at(path+".policies", i), "needs type Pods or Percent, a positive value and a periodSeconds from 1 to 1800")
		}
	}
}
