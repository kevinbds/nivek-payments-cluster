// Package store keeps the desired and the observed state of the cluster in
// memory and on the volume of the control plane.
package store

import (
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
)

// Deployment is the manifest plus what the controllers know about it.
// Spec.Replicas is never nil here.
type Deployment struct {
	manifest.Deployment
	// Generation counts changes of the spec. Status.ObservedGeneration follows
	// it when the controller has acted on that spec.
	Generation int64            `json:"generation"`
	CreatedAt  time.Time        `json:"createdAt"`
	Status     DeploymentStatus `json:"status"`
	// For scale to zero: how many pods a request to start brings, and when the
	// last one came.
	OnDemand int       `json:"onDemand,omitempty"`
	WantedAt time.Time `json:"wantedAt,omitzero"`
}

// Replicas is the wanted number of pods.
func (d *Deployment) Replicas() int { return *d.Spec.Replicas }

// DeploymentStatus has the names of the Kubernetes API, plus the rollout.
type DeploymentStatus struct {
	ObservedGeneration  int64       `json:"observedGeneration"`
	Replicas            int         `json:"replicas"`
	UpdatedReplicas     int         `json:"updatedReplicas"`
	ReadyReplicas       int         `json:"readyReplicas"`
	AvailableReplicas   int         `json:"availableReplicas"`
	UnavailableReplicas int         `json:"unavailableReplicas"`
	Conditions          []Condition `json:"conditions,omitempty"`
	Rollout             Rollout     `json:"rollout"`
}

// Rollout is the progress towards the current template.
type Rollout struct {
	Hash     string `json:"hash,omitempty"`
	Revision int    `json:"revision"`
	Complete bool   `json:"complete"`
	Expired  bool   `json:"expired"` // the deadline passed without progress
	// The deadline counts from the last progress. Progress is a new best, not
	// any change: a pod that flaps would otherwise extend the deadline forever.
	ProgressAt    time.Time `json:"progressAt,omitzero"`
	BestAvailable int       `json:"bestAvailable"`
	FewestOld     int       `json:"fewestOld"`
	// FailedHash is the revision that was abandoned by the last rollback.
	FailedHash string `json:"failedHash,omitempty"`
	// RolledBackTo is the current revision when a rollback chose it, and not a
	// manifest.
	RolledBackTo string `json:"rolledBackTo,omitempty"`
}

// Condition types of a Deployment and of an Autoscaler.
const (
	Available     = "Available"
	Progressing   = "Progressing"
	ScalingActive = "ScalingActive"
)

// Condition is a yes or no with a reason, as in Kubernetes.
type Condition struct {
	Type    string    `json:"type"`
	Status  bool      `json:"status"`
	Reason  string    `json:"reason"`
	Message string    `json:"message,omitempty"`
	Since   time.Time `json:"lastTransitionTime"`
}

// SetCondition returns the list with c in it. The time only moves when the
// status does. The input is not modified: objects in the store are immutable.
func SetCondition(list []Condition, c Condition) []Condition {
	out := make([]Condition, 0, len(list)+1)
	for _, old := range list {
		if old.Type != c.Type {
			out = append(out, old)
		} else if old.Status == c.Status {
			c.Since = old.Since
		}
	}
	return append(out, c)
}

// ReplicaSet is one revision of a Deployment and how many pods it should have.
type ReplicaSet struct {
	Name       string                `json:"name"`
	Deployment string                `json:"deployment"`
	Hash       string                `json:"hash"`
	Revision   int                   `json:"revision"`
	Replicas   int                   `json:"replicas"`
	Template   *manifest.PodTemplate `json:"template"`
	CreatedAt  time.Time             `json:"createdAt"`
	// Proven is set when all replicas of the revision were available, the last
	// time a manifest asked for it. Only a proven revision is a target for a
	// rollback.
	Proven bool `json:"proven"`
}

// PodState is where the container of a pod is.
type PodState string

// States of a pod. The reason says more about Waiting.
const (
	PodWaiting  PodState = "Waiting"
	PodCreating PodState = "Creating"
	PodRunning  PodState = "Running"
)

// Reasons of a pod that is not running.
const (
	ReasonUnschedulable   = "Unschedulable"
	ReasonPending         = "Pending"
	ReasonCreating        = "ContainerCreating"
	ReasonConfigError     = "CreateContainerConfigError"
	ReasonStartError      = "RunContainerError"
	ReasonCrashLoop       = "CrashLoopBackOff"
	ReasonHostRestarted   = "HostRestarted"
	ReasonLivenessFailed  = "LivenessProbeFailed"
	ReasonStartupFailed   = "StartupProbeFailed"
	ReasonReadinessFailed = "ReadinessProbeFailed"
	ReasonNodeNotReady    = "NodeNotReady"
)

// Pod is one replica. It keeps its name when its container restarts.
type Pod struct {
	Name       string                `json:"name"`
	Deployment string                `json:"deployment"`
	ReplicaSet string                `json:"replicaSet"`
	Hash       string                `json:"hash"`
	Labels     map[string]string     `json:"labels"`
	Template   *manifest.PodTemplate `json:"template"`
	Sequence   int64                 `json:"sequence"` // creation order
	CreatedAt  time.Time             `json:"createdAt"`

	Scheduled bool `json:"scheduled"` // holds its memory and its volume
	// Node is the device that joined where the pod runs, and empty for this one.
	Node string `json:"node,omitempty"`
	// Unreachable is true while that device does not answer. Nobody knows then
	// how the pod is.
	Unreachable bool `json:"unreachable,omitempty"`

	State   PodState `json:"state"`
	Reason  string   `json:"reason,omitempty"`
	Message string   `json:"message,omitempty"`

	Starts    int       `json:"starts"`   // containers created, also tells one from the next
	Restarts  int       `json:"restarts"` // restarts after an exit
	StartedAt time.Time `json:"startedAt,omitzero"`
	Started   bool      `json:"started"` // the startup probe passed
	Ready     bool      `json:"ready"`
	ReadyAt   time.Time `json:"readyAt,omitzero"`
	// Unhealthy is the reason to kill a container that failed a probe.
	Unhealthy string `json:"unhealthy,omitempty"`

	LastExit *Exit         `json:"lastExit,omitempty"`
	Backoff  time.Duration `json:"backoff,omitempty"`
	RetryAt  time.Time     `json:"retryAt,omitzero"`

	DeletedAt time.Time `json:"deletedAt,omitzero"`
	// ReleasedAt is when the last service stopped sending connections here.
	ReleasedAt time.Time `json:"releasedAt,omitzero"`
}

// Exit is how a container ended.
type Exit struct {
	Code      int       `json:"code"`
	Reason    string    `json:"reason"`
	Message   string    `json:"message,omitempty"`
	StartedAt time.Time `json:"startedAt,omitzero"`
	At        time.Time `json:"at"`
}

// Memory is the limit of the pod in bytes.
func (p *Pod) Memory() int64 { return p.Template.Container().Resources.Limits.Memory.Value() }

// Deleting is true from the request to remove the pod until it is gone.
func (p *Pod) Deleting() bool { return !p.DeletedAt.IsZero() }

// Serving is true while the pod takes work: it passed its probes, its node
// answers and nobody asked it to stop.
func (p *Pod) Serving() bool { return p.Ready && !p.Unreachable && !p.Deleting() }

// AvailableAt tells when a ready pod counts as available.
func (p *Pod) AvailableAt(minReady time.Duration) (time.Time, bool) {
	return p.ReadyAt.Add(minReady), p.Serving()
}

// NodeName is where the pod runs, or "" while it waits for a place.
func (p *Pod) NodeName() string {
	switch {
	case !p.Scheduled:
		return ""
	case p.Node == "":
		return LocalNode
	}
	return p.Node
}

// Phase is the one-word summary people read: the reason when there is one.
func (p *Pod) Phase() string {
	switch {
	case p.Deleting():
		return "Terminating"
	case p.State == PodRunning:
		return "Running"
	case !p.Scheduled:
		return ReasonPending
	case p.State == PodCreating || p.Reason == "":
		return ReasonCreating
	}
	return p.Reason
}

// LocalNode is this device. It always answers: the control plane runs on it.
const LocalNode = "local"

// Node is a device that runs pods.
type Node struct {
	Name     string
	Labels   map[string]string
	Taints   []manifest.Taint
	Memory   int64 // what its pods may have, in bytes
	JoinedAt time.Time
	Ready    bool
	ReadyAt  time.Time // when Ready became what it is
}

// Service is the manifest as it was applied.
type Service struct {
	manifest.Service
	CreatedAt time.Time `json:"createdAt"`
}

// Endpoints are the ready pods behind a service, as the host knows them.
type Endpoints struct {
	Service string                 `json:"service"`
	Ports   []manifest.ServicePort `json:"ports"`
	Pods    []string               `json:"pods"`
}

// Autoscaler is the manifest plus the last decision.
type Autoscaler struct {
	manifest.Autoscaler
	CreatedAt time.Time        `json:"createdAt"`
	Status    AutoscalerStatus `json:"status"`
}

// AutoscalerStatus shows what the controller read and wanted.
type AutoscalerStatus struct {
	CurrentReplicas int         `json:"currentReplicas"`
	DesiredReplicas int         `json:"desiredReplicas"`
	Metric          int64       `json:"metric"` // messages pending at the last reading
	LastScaleAt     time.Time   `json:"lastScaleTime,omitzero"`
	Conditions      []Condition `json:"conditions,omitempty"`
}
