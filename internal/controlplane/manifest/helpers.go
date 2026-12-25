package manifest

import (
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
