package manifest

import (
	"slices"
	"strconv"
	"strings"
	"time"
)

// Matches tells whether labels satisfy an equality selector. An empty selector
// matches nothing, as in a Service.
func Matches(selector, labels map[string]string) bool {
	for k, v := range selector {
		if got, ok := labels[k]; !ok || got != v {
			return false
		}
	}
	return len(selector) > 0
}

// ScaleToZero tells whether the Deployment waits for a request to start.
func (d *Deployment) ScaleToZero() bool {
	return d.Metadata.Annotations[AnnotationScaleToZero] == "true"
}

// IdleTimeout is how long a scale-to-zero Deployment stays after the last
// request. Zero means that it stays.
func (d *Deployment) IdleTimeout() time.Duration {
	n, _ := strconv.Atoi(d.Metadata.Annotations[AnnotationIdleSeconds])
	return time.Duration(n) * time.Second
}

// Container returns the only container.
func (t *PodTemplate) Container() *Container { return &t.Spec.Containers[0] }

// Image is the image of the browser runtime: the annotation, or the last part
// of the container image without tag and digest.
func (t *PodTemplate) Image() string {
	if v := t.Metadata.Annotations[AnnotationImage]; v != "" {
		return v
	}
	return lastName(t.Container().Image)
}

func lastName(image string) string {
	name, _, _ := strings.Cut(image, "@")
	name = name[strings.LastIndexByte(name, '/')+1:]
	name, _, _ = strings.Cut(name, ":")
	return name
}

// ValidImage tells whether a name may be the last part of an image. It is also
// the name of a file, so it must never be a path.
func ValidImage(name string) bool { return imageName.MatchString(name) }

// Claim is the claim the pods mount, or "".
func (t *PodTemplate) Claim() string {
	if len(t.Spec.Volumes) == 0 || t.Spec.Volumes[0].PersistentVolumeClaim == nil {
		return ""
	}
	return t.Spec.Volumes[0].PersistentVolumeClaim.ClaimName
}

// Egress is what the pods may connect to, as service:port. It is nil without
// the annotation, which is not the same as an empty list.
func (t *PodTemplate) Egress() []string {
	v, ok := t.Metadata.Annotations[AnnotationEgress]
	if !ok {
		return nil
	}
	return append([]string{}, strings.Fields(v)...)
}

// Matches tells whether a node with these labels satisfies the term.
func (t *NodeTerm) Matches(labels map[string]string) bool {
	return !slices.ContainsFunc(t.MatchExpressions, func(e NodeExpression) bool {
		v, ok := labels[e.Key]
		switch e.Operator {
		case OpIn:
			return !ok || !slices.Contains(e.Values, v)
		case OpNotIn:
			return ok && slices.Contains(e.Values, v)
		case OpExists:
			return !ok
		default:
			return ok
		}
	})
}

// Preference adds up the weights of the terms that a node satisfies.
func (s *PodSpec) Preference(labels map[string]string) int {
	sum := 0
	if s.Affinity != nil && s.Affinity.NodeAffinity != nil {
		for _, p := range s.Affinity.NodeAffinity.Preferred {
			if p.Preference.Matches(labels) {
				sum += p.Weight
			}
		}
	}
	return sum
}

// Tolerates tells whether the toleration covers the taint.
func (t Toleration) Tolerates(taint Taint) bool {
	return (t.Effect == "" || t.Effect == taint.Effect) &&
		(t.Key == "" || t.Key == taint.Key) &&
		(t.Operator == OpExists || t.Value == taint.Value)
}

// Untolerated returns the first taint that keeps new pods away, or nil.
func (s *PodSpec) Untolerated(taints []Taint) *Taint {
	for i, taint := range taints {
		if !slices.ContainsFunc(s.Tolerations, func(t Toleration) bool { return t.Tolerates(taint) }) {
			return &taints[i]
		}
	}
	return nil
}

// ToleratesFor is how long a pod stays on a node after it got a NoExecute
// taint: the shortest time among the tolerations that cover it. always means
// that none of them has a limit, and fallback is for a pod that says nothing.
func (s *PodSpec) ToleratesFor(taint Taint, fallback time.Duration) (limit time.Duration, always bool) {
	covered := false
	always = true
	for _, t := range s.Tolerations {
		if !t.Tolerates(taint) {
			continue
		}
		covered = true
		if t.TolerationSeconds == nil {
			continue
		}
		if d := max(0, time.Duration(*t.TolerationSeconds)*time.Second); always || d < limit {
			limit, always = d, false
		}
	}
	if !covered {
		return fallback, false
	}
	return limit, always
}

// ResolvePort turns the name of a container port into its number.
func (c *Container) ResolvePort(v IntOrString) (int, bool) {
	if v.IsNumber() {
		return v.Int, true
	}
	for _, p := range c.Ports {
		if p.Name == v.Str && v.Str != "" {
			return p.ContainerPort, true
		}
	}
	return 0, false
}
