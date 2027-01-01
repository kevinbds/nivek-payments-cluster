// Package manifest reads the subset of Kubernetes YAML this cluster supports.
// Names, structure and defaults are the ones of the real API, so the same
// files apply to a real cluster. What is outside the subset is an error.
package manifest

// Kinds of the subset, in the order they are applied.
const (
	KindConfigMap  = "ConfigMap"
	KindClaim      = "PersistentVolumeClaim"
	KindService    = "Service"
	KindDeployment = "Deployment"
	KindAutoscaler = "HorizontalPodAutoscaler"
)

// Annotations that only this control plane reads. A real cluster ignores them.
const (
	annotationPrefix = "cluster.browser/"
	// AnnotationImage, on the pod template, names the browser image when it is
	// not the last part of the container image.
	AnnotationImage = annotationPrefix + "image"
	// AnnotationScaleToZero, on a Deployment, keeps it at zero replicas until
	// somebody asks for it through the API.
	AnnotationScaleToZero = annotationPrefix + "scale-to-zero"
	// AnnotationIdleSeconds stops a scale-to-zero Deployment that long after
	// the last request to start it. Without it the pods stay.
	AnnotationIdleSeconds = annotationPrefix + "idle-seconds"
	// AnnotationEgress, on the pod template, lists the only services that the
	// pod may connect to, as service:port with spaces between them. On another
	// cluster this is a NetworkPolicy. A pod without it reaches everything on
	// this device and nothing on one that joined.
	AnnotationEgress = annotationPrefix + "egress"
)

// TaintGuest is on every device that joined. A pod only goes there when its
// manifest tolerates it, because the device may belong to anybody.
const TaintGuest = annotationPrefix + "guest"

// TaintUnreachable is on a node that stopped answering, as in Kubernetes.
const TaintUnreachable = "node.kubernetes.io/unreachable"

// LabelHostname is on every node, with its name.
const LabelHostname = "kubernetes.io/hostname"

// MetricConsumerPending counts the messages of a JetStream consumer that were
// not acknowledged yet, waiting or in progress.
const MetricConsumerPending = "nats_consumer_pending"

// Metadata names an object.
type Metadata struct {
	Name        string            `json:"name"`
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

// ConfigMap holds environment variables shared by many pods.
type ConfigMap struct {
	Metadata Metadata          `json:"metadata"`
	Data     map[string]string `json:"data,omitempty"`
}

// Claim is a PersistentVolumeClaim.
type Claim struct {
	Metadata Metadata  `json:"metadata"`
	Spec     ClaimSpec `json:"spec"`
}

// ClaimSpec is the wanted volume. The size is a request, as on every
// provisioner without quotas: nothing here enforces it.
type ClaimSpec struct {
	AccessModes []string       `json:"accessModes"`
	Resources   ClaimResources `json:"resources"`
}

// ClaimResources holds the requested size.
type ClaimResources struct {
	Requests StorageList `json:"requests"`
}

// StorageList is a resource list with only storage.
type StorageList struct {
	Storage Quantity `json:"storage"`
}

// Service gives a stable name to the ready pods that match the selector.
type Service struct {
	Metadata Metadata    `json:"metadata"`
	Spec     ServiceSpec `json:"spec"`
}

// ServiceSpec only knows type ClusterIP.
type ServiceSpec struct {
	Type     string            `json:"type,omitempty"`
	Selector map[string]string `json:"selector"`
	Ports    []ServicePort     `json:"ports"`
}

// ServicePort must have the same number on the service and on the pod: the pod
// network routes names, not ports.
type ServicePort struct {
	Name       string      `json:"name,omitempty"`
	Protocol   string      `json:"protocol,omitempty"`
	Port       int         `json:"port"`
	TargetPort IntOrString `json:"targetPort,omitzero"`
}

// Deployment keeps a number of equal pods running.
type Deployment struct {
	Metadata Metadata       `json:"metadata"`
	Spec     DeploymentSpec `json:"spec"`
}

// DeploymentSpec is the desired state. Replicas is nil when the file leaves it
// to an autoscaler or to the value already in the cluster.
type DeploymentSpec struct {
	Replicas                *int               `json:"replicas,omitempty"`
	Selector                Selector           `json:"selector"`
	Strategy                DeploymentStrategy `json:"strategy,omitzero"`
	MinReadySeconds         int                `json:"minReadySeconds,omitempty"`
	RevisionHistoryLimit    *int               `json:"revisionHistoryLimit,omitempty"`
	ProgressDeadlineSeconds *int               `json:"progressDeadlineSeconds,omitempty"`
	Template                PodTemplate        `json:"template"`
}

// Selector matches labels by equality.
type Selector struct {
	MatchLabels map[string]string `json:"matchLabels"`
}

// Strategy types of a Deployment.
const (
	RollingUpdate = "RollingUpdate"
	Recreate      = "Recreate"
)

// DeploymentStrategy says how pods are replaced.
type DeploymentStrategy struct {
	Type          string              `json:"type,omitempty"`
	RollingUpdate *RollingUpdateLimit `json:"rollingUpdate,omitempty"`
}

// RollingUpdateLimit bounds how far a rollout may move from the replica count.
type RollingUpdateLimit struct {
	MaxSurge       IntOrString `json:"maxSurge,omitzero"`
	MaxUnavailable IntOrString `json:"maxUnavailable,omitzero"`
}

// PodTemplate is what a revision is made of.
type PodTemplate struct {
	Metadata TemplateMetadata `json:"metadata"`
	Spec     PodSpec          `json:"spec"`
}

// TemplateMetadata has no name: pods get theirs from the Deployment.
type TemplateMetadata struct {
	Labels      map[string]string `json:"labels"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

// PodSpec has exactly one container.
type PodSpec struct {
	TerminationGracePeriodSeconds *int              `json:"terminationGracePeriodSeconds,omitempty"`
	RestartPolicy                 string            `json:"restartPolicy,omitempty"`
	NodeSelector                  map[string]string `json:"nodeSelector,omitempty"`
	Affinity                      *Affinity         `json:"affinity,omitempty"`
	Tolerations                   []Toleration      `json:"tolerations,omitempty"`
	Containers                    []Container       `json:"containers"`
	Volumes                       []Volume          `json:"volumes,omitempty"`
}

// Affinity only knows nodes.
type Affinity struct {
	NodeAffinity *NodeAffinity `json:"nodeAffinity,omitempty"`
}

// NodeAffinity is a preference: the pod goes elsewhere when it cannot have it.
// What it requires is said with NodeSelector.
type NodeAffinity struct {
	Preferred []PreferredNode `json:"preferredDuringSchedulingIgnoredDuringExecution,omitempty"`
}

// PreferredNode adds its weight to the nodes that match.
type PreferredNode struct {
	Weight     int      `json:"weight"`
	Preference NodeTerm `json:"preference"`
}

// NodeTerm matches a node when all its expressions do.
type NodeTerm struct {
	MatchExpressions []NodeExpression `json:"matchExpressions"`
}

// NodeExpression is about one label of a node.
type NodeExpression struct {
	Key      string   `json:"key"`
	Operator string   `json:"operator"`
	Values   []string `json:"values,omitempty"`
}

// Operators of an expression and of a toleration.
const (
	OpIn           = "In"
	OpNotIn        = "NotIn"
	OpExists       = "Exists"
	OpDoesNotExist = "DoesNotExist"
	OpEqual        = "Equal"
)

// Effects of a taint.
const (
	NoSchedule = "NoSchedule"
	NoExecute  = "NoExecute"
)

// Taint keeps pods away from a node. Only the control plane sets them.
type Taint struct {
	Key    string `json:"key"`
	Value  string `json:"value,omitempty"`
	Effect string `json:"effect"`
}

// Toleration lets a pod be where a taint is. An empty effect or key means all.
type Toleration struct {
	Key               string `json:"key,omitempty"`
	Operator          string `json:"operator,omitempty"`
	Value             string `json:"value,omitempty"`
	Effect            string `json:"effect,omitempty"`
	TolerationSeconds *int   `json:"tolerationSeconds,omitempty"`
}

// Container is the program of the pod.
type Container struct {
	Name           string          `json:"name"`
	Image          string          `json:"image"`
	Args           []string        `json:"args,omitempty"`
	Env            []EnvVar        `json:"env,omitempty"`
	EnvFrom        []EnvFrom       `json:"envFrom,omitempty"`
	Ports          []ContainerPort `json:"ports,omitempty"`
	Resources      Resources       `json:"resources"`
	StartupProbe   *Probe          `json:"startupProbe,omitempty"`
	ReadinessProbe *Probe          `json:"readinessProbe,omitempty"`
	LivenessProbe  *Probe          `json:"livenessProbe,omitempty"`
	VolumeMounts   []VolumeMount   `json:"volumeMounts,omitempty"`
}

// EnvVar is a literal value or a key of a ConfigMap.
type EnvVar struct {
	Name      string     `json:"name"`
	Value     string     `json:"value,omitempty"`
	ValueFrom *EnvSource `json:"valueFrom,omitempty"`
}

// EnvSource points to one key of a ConfigMap.
type EnvSource struct {
	ConfigMapKeyRef *ConfigMapKey `json:"configMapKeyRef,omitempty"`
}

// ConfigMapKey is a key of a named ConfigMap.
type ConfigMapKey struct {
	Name string `json:"name"`
	Key  string `json:"key"`
}

// EnvFrom imports a whole ConfigMap.
type EnvFrom struct {
	ConfigMapRef *ConfigMapRef `json:"configMapRef,omitempty"`
}

// ConfigMapRef names a ConfigMap.
type ConfigMapRef struct {
	Name string `json:"name"`
}

// ContainerPort documents a port and gives it a name for the probes.
type ContainerPort struct {
	Name          string `json:"name,omitempty"`
	ContainerPort int    `json:"containerPort"`
	Protocol      string `json:"protocol,omitempty"`
}

// Resources only knows memory: neither host can limit CPU.
type Resources struct {
	Requests MemoryList `json:"requests,omitzero"`
	Limits   MemoryList `json:"limits"`
}

// MemoryList is a resource list with only memory.
type MemoryList struct {
	Memory Quantity `json:"memory,omitzero"`
}

// Probe asks a pod how it is. Exactly one of HTTPGet and TCPSocket is set.
type Probe struct {
	HTTPGet             *HTTPGet   `json:"httpGet,omitempty"`
	TCPSocket           *TCPSocket `json:"tcpSocket,omitempty"`
	InitialDelaySeconds int        `json:"initialDelaySeconds,omitempty"`
	PeriodSeconds       int        `json:"periodSeconds,omitempty"`
	TimeoutSeconds      int        `json:"timeoutSeconds,omitempty"`
	SuccessThreshold    int        `json:"successThreshold,omitempty"`
	FailureThreshold    int        `json:"failureThreshold,omitempty"`
}

// HTTPGet succeeds with a status from 200 to 399.
type HTTPGet struct {
	Path string      `json:"path,omitempty"`
	Port IntOrString `json:"port"`
}

// TCPSocket succeeds when the connection opens.
type TCPSocket struct {
	Port IntOrString `json:"port"`
}

// Volume brings a claim into the pod.
type Volume struct {
	Name                  string       `json:"name"`
	PersistentVolumeClaim *ClaimSource `json:"persistentVolumeClaim,omitempty"`
}

// ClaimSource names a PersistentVolumeClaim.
type ClaimSource struct {
	ClaimName string `json:"claimName"`
}

// VolumeMount is where the volume appears.
type VolumeMount struct {
	Name      string `json:"name"`
	MountPath string `json:"mountPath"`
}

// Autoscaler is a HorizontalPodAutoscaler of autoscaling/v2.
type Autoscaler struct {
	Metadata Metadata       `json:"metadata"`
	Spec     AutoscalerSpec `json:"spec"`
}

// AutoscalerSpec has exactly one external metric.
type AutoscalerSpec struct {
	ScaleTargetRef ScaleTargetRef `json:"scaleTargetRef"`
	MinReplicas    *int           `json:"minReplicas,omitempty"`
	MaxReplicas    int            `json:"maxReplicas"`
	Metrics        []Metric       `json:"metrics"`
	Behavior       Behavior       `json:"behavior,omitzero"`
}

// ScaleTargetRef points to a Deployment.
type ScaleTargetRef struct {
	APIVersion string `json:"apiVersion,omitempty"`
	Kind       string `json:"kind"`
	Name       string `json:"name"`
}

// Metric is one external metric.
type Metric struct {
	Type     string          `json:"type"`
	External *ExternalMetric `json:"external"`
}

// ExternalMetric is a metric that no Kubernetes object owns.
type ExternalMetric struct {
	Metric MetricIdentifier `json:"metric"`
	Target MetricTarget     `json:"target"`
}

// MetricIdentifier selects the series: labels stream and consumer.
type MetricIdentifier struct {
	Name     string   `json:"name"`
	Selector Selector `json:"selector"`
}

// Target types of a metric.
const (
	TargetAverageValue = "AverageValue"
	TargetValue        = "Value"
)

// MetricTarget is the value to hold, per pod or in total.
type MetricTarget struct {
	Type         string   `json:"type"`
	AverageValue Quantity `json:"averageValue,omitzero"`
	Value        Quantity `json:"value,omitzero"`
}

// Behavior limits how fast an autoscaler moves.
type Behavior struct {
	ScaleUp   *ScalingRules `json:"scaleUp,omitempty"`
	ScaleDown *ScalingRules `json:"scaleDown,omitempty"`
}

// ScalingRules of one direction.
type ScalingRules struct {
	StabilizationWindowSeconds *int            `json:"stabilizationWindowSeconds,omitempty"`
	SelectPolicy               string          `json:"selectPolicy,omitempty"`
	Policies                   []ScalingPolicy `json:"policies,omitempty"`
}

// Values of the scaling rules.
const (
	SelectMax      = "Max"
	SelectMin      = "Min"
	SelectDisabled = "Disabled"
	PolicyPods     = "Pods"
	PolicyPercent  = "Percent"
)

// ScalingPolicy is how much may change in a period.
type ScalingPolicy struct {
	Type          string `json:"type"`
	Value         int    `json:"value"`
	PeriodSeconds int    `json:"periodSeconds"`
}
