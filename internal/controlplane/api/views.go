package api

import (
	"cmp"
	"slices"
	"time"

	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/journal"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/manifest"
	"github.com/kevinbds/nivek-payments-cluster/internal/controlplane/store"
)

// metadataView, spec and status have the names of the Kubernetes API.
type metadataView struct {
	manifest.Metadata
	Generation int64     `json:"generation,omitempty"`
	CreatedAt  time.Time `json:"creationTimestamp"`
}

type deploymentView struct {
	Metadata   metadataView            `json:"metadata"`
	Spec       manifest.DeploymentSpec `json:"spec"`
	Status     store.DeploymentStatus  `json:"status"`
	Revisions  []revisionView          `json:"revisions"`
	Autoscaler *autoscalerView         `json:"autoscaler,omitempty"`
	OnDemand   *onDemandView           `json:"onDemand,omitempty"`
}

// revisionView is one replica set, newest first.
type revisionView struct {
	Name      string               `json:"name"`
	Hash      string               `json:"hash"`
	Revision  int                  `json:"revision"`
	Current   bool                 `json:"current"`
	Proven    bool                 `json:"proven"`
	Replicas  int                  `json:"replicas"`
	Ready     int                  `json:"readyReplicas"`
	CreatedAt time.Time            `json:"createdAt"`
	Template  manifest.PodTemplate `json:"template"`
}

type autoscalerView struct {
	Name   string                  `json:"name"`
	Spec   manifest.AutoscalerSpec `json:"spec"`
	Status store.AutoscalerStatus  `json:"status"`
}

// onDemandView tells when a scale-to-zero Deployment will stop.
type onDemandView struct {
	Replicas int        `json:"replicas"`
	StopsAt  *time.Time `json:"stopsAt,omitempty"`
}

func viewDeployment(t *store.Tables, d *store.Deployment) deploymentView {
	v := deploymentView{Metadata: metadataView{d.Metadata, d.Generation, d.CreatedAt}, Spec: d.Spec, Status: d.Status, Revisions: []revisionView{}}
	for _, rs := range t.ReplicaSets.List() {
		if rs.Deployment != d.Metadata.Name {
			continue
		}
		r := revisionView{Name: rs.Name, Hash: rs.Hash, Revision: rs.Revision, Current: rs.Hash == d.Status.Rollout.Hash, Proven: rs.Proven,
			Replicas: rs.Replicas, CreatedAt: rs.CreatedAt, Template: *rs.Template}
		for _, p := range t.PodsOf(rs.Name) {
			if p.Serving() {
				r.Ready++
			}
		}
		v.Revisions = append(v.Revisions, r)
	}
	slices.SortFunc(v.Revisions, func(a, b revisionView) int { return cmp.Compare(b.Revision, a.Revision) })
	for _, a := range t.Autoscalers.List() {
		if a.Spec.ScaleTargetRef.Name == d.Metadata.Name {
			v.Autoscaler = &autoscalerView{a.Metadata.Name, a.Spec, a.Status}
		}
	}
	if d.ScaleToZero() {
		v.OnDemand = &onDemandView{Replicas: d.OnDemand}
		if idle := d.IdleTimeout(); idle > 0 && d.Replicas() > 0 {
			at := d.WantedAt.Add(idle)
			v.OnDemand.StopsAt = &at
		}
	}
	return v
}

type serviceView struct {
	Metadata metadataView         `json:"metadata"`
	Spec     manifest.ServiceSpec `json:"spec"`
	// Endpoints are the ready pods that receive connections now.
	Endpoints []string `json:"endpoints"`
}

func viewService(t *store.Tables, s *store.Service) serviceView {
	v := serviceView{Metadata: metadataView{Metadata: s.Metadata, CreatedAt: s.CreatedAt}, Spec: s.Spec, Endpoints: []string{}}
	if e := t.Endpoints.Get(s.Metadata.Name); e != nil {
		v.Endpoints = e.Pods
	}
	return v
}

type podView struct {
	Name       string            `json:"name"`
	Deployment string            `json:"deployment"`
	Node       string            `json:"node,omitempty"` // missing while it waits for one
	Hash       string            `json:"hash"`
	Labels     map[string]string `json:"labels"`
	Image      string            `json:"image"`
	Phase      string            `json:"phase"`
	Ready      bool              `json:"ready"`
	Reason     string            `json:"reason,omitempty"`
	Message    string            `json:"message,omitempty"`
	Restarts   int               `json:"restarts"`
	LastExit   *store.Exit       `json:"lastExit,omitempty"`
	RetryAt    *time.Time        `json:"retryAt,omitempty"`
	CreatedAt  time.Time         `json:"createdAt"`
	StartedAt  *time.Time        `json:"startedAt,omitempty"`
	DeletedAt  *time.Time        `json:"deletedAt,omitempty"`
	Memory     podMemory         `json:"memory"`
}

type podMemory struct {
	LimitBytes int64 `json:"limitBytes"`
	UsedBytes  int64 `json:"usedBytes,omitzero"` // last measurement, missing when there is none
}

func viewPod(p *store.Pod, output *journal.Pods) podView {
	v := podView{Name: p.Name, Deployment: p.Deployment, Node: p.NodeName(), Hash: p.Hash, Labels: p.Labels, Image: p.Template.Image(), Phase: p.Phase(),
		Ready: p.Serving(), Reason: p.Reason, Message: p.Message, Restarts: p.Restarts, LastExit: p.LastExit,
		CreatedAt: p.CreatedAt, StartedAt: optional(p.StartedAt), DeletedAt: optional(p.DeletedAt),
		Memory: podMemory{LimitBytes: p.Memory(), UsedBytes: used(p, output)}}
	if p.Reason == store.ReasonCrashLoop {
		v.RetryAt = optional(p.RetryAt)
	}
	if p.Unreachable {
		v.Reason, v.Message = store.ReasonNodeNotReady, "node "+p.Node+" does not answer"
	}
	return v
}

type nodeView struct {
	Name     string            `json:"name"`
	Labels   map[string]string `json:"labels"`
	Taints   []manifest.Taint  `json:"taints"`
	Status   string            `json:"status"` // Ready or NotReady
	Since    time.Time         `json:"since"`  // of the status
	JoinedAt time.Time         `json:"joinedAt"`
	// HeardAt is the last sign of life, missing for the device of the control plane.
	HeardAt *time.Time `json:"heardAt,omitempty"`
	Memory  nodeMemory `json:"memory"`
}

type nodeMemory struct {
	CapacityBytes int64 `json:"capacityBytes"`
	ReservedBytes int64 `json:"reservedBytes"`
	UsedBytes     int64 `json:"usedBytes"`
}

func viewNode(n *store.Node, heard time.Time, reserved, used int64) nodeView {
	v := nodeView{Name: n.Name, Labels: n.Labels, Taints: n.Taints, Status: "Ready", Since: n.ReadyAt, JoinedAt: n.JoinedAt, HeardAt: optional(heard),
		Memory: nodeMemory{CapacityBytes: n.Memory, ReservedBytes: reserved, UsedBytes: used}}
	if !n.Ready {
		v.Status = "NotReady"
	}
	if v.Taints == nil {
		v.Taints = []manifest.Taint{}
	}
	return v
}

// used is zero for a pod without a container: the last measurement was of one
// that ended.
func used(p *store.Pod, output *journal.Pods) int64 {
	if p.State != store.PodRunning {
		return 0
	}
	return output.Memory(p.Name)
}

func optional(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

type clusterView struct {
	Memory struct {
		BudgetBytes   int64 `json:"budgetBytes"`   // of all nodes
		ReservedBytes int64 `json:"reservedBytes"` // limits of the scheduled pods
		UsedBytes     int64 `json:"usedBytes"`     // last measurement
	} `json:"memory"`
	Pods struct {
		Total   int `json:"total"`
		Ready   int `json:"ready"`
		Pending int `json:"pending"`
	} `json:"pods"`
	Nodes struct {
		Total int `json:"total"`
		Ready int `json:"ready"`
	} `json:"nodes"`
}
