package v1alpha1

import (
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// SynapseAgent is a Synapse agent run by the operator on every node it
// selects. The operator renders its configuration and creates the DaemonSet
// for it.
//
// The name is capped below the 63-character limit of a label value to leave
// room for the suffixes of the objects derived from it.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=synagent,categories=synapse
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].reason`
// +kubebuilder:printcolumn:name="Nodes",type=integer,JSONPath=`.status.desiredNumberScheduled`
// +kubebuilder:printcolumn:name="Ready-Pods",type=integer,JSONPath=`.status.numberReady`
// +kubebuilder:printcolumn:name="Updated",type=integer,JSONPath=`.status.updatedNumberScheduled`
// +kubebuilder:printcolumn:name="Image",type=string,JSONPath=`.spec.image`,priority=1
// +kubebuilder:printcolumn:name="Config",type=string,JSONPath=`.status.configHash`,priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.size() <= 48",message="metadata.name must be at most 48 characters"
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z]([-a-z0-9]*[a-z0-9])?$')",message="metadata.name must be a DNS-1035 label: lower-case letters, digits and '-', starting with a letter"
type SynapseAgent struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the desired state of the agent.
	Spec   SynapseAgentSpec   `json:"spec"`
	Status SynapseAgentStatus `json:"status,omitempty"`
}

// SynapseAgentList is a list of SynapseAgent.
//
// +kubebuilder:object:root=true
type SynapseAgentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SynapseAgent `json:"items"`
}

// SynapseAgentSpec is the desired state of a SynapseAgent.
type SynapseAgentSpec struct {
	// Image is the Synapse container image, tag or digest included.
	//
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`

	// ImagePullSecrets are the Secrets used to pull Image.
	//
	// +optional
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`

	// ConfigCheck sets whether Synapse checks a configuration before the
	// agent pods are given it. Unset is IfPossible. A change that reaches
	// running pods without a restart, such as HOME_NET or the rules, is not
	// checked.
	//
	// +optional
	ConfigCheck *ConfigCheckSpec `json:"configCheck,omitempty"`

	// Resources are the compute resources of the agent container.
	//
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`

	// NodeSelector restricts the nodes the agent pods run on. The agent runs
	// on Linux nodes only, so the kubernetes.io/os label, when present, has
	// to be linux.
	//
	// +optional
	// +kubebuilder:validation:XValidation:rule="!('kubernetes.io/os' in self) || self['kubernetes.io/os'] == 'linux'",message="agents run on Linux nodes only"
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// Tolerations are the taints the agent pods tolerate. Unset, the agent
	// tolerates every taint, so it runs on every selected node. An explicit
	// empty list means it tolerates none.
	//
	// +optional
	// +kubebuilder:default={{operator: Exists}}
	Tolerations []corev1.Toleration `json:"tolerations"`

	// Affinity is the scheduling affinity of the agent pods.
	//
	// +optional
	Affinity *corev1.Affinity `json:"affinity,omitempty"`

	// PriorityClassName is the priority class of the agent pods.
	//
	// +optional
	PriorityClassName string `json:"priorityClassName,omitempty"`

	// UpdateStrategy is the update strategy of the DaemonSet. Empty means a
	// rolling update that takes one node down at a time.
	//
	// +optional
	UpdateStrategy *appsv1.DaemonSetUpdateStrategy `json:"updateStrategy,omitempty"`

	// HostPID runs the agent pods in the process namespace of their node, so
	// the agent can see the host's processes. Unset means true on Linux.
	//
	// +optional
	HostPID *bool `json:"hostPID,omitempty"`

	// HostNetwork runs the agent pods in the network namespace of their node.
	// Unset means true. With false the pod has its own network namespace and
	// no bpffs of the node, so it inspects and protects only the traffic of
	// its own pod. XDP does not attach there: capture uses AF_PACKET and the
	// firewall nftables or iptables. Switching an existing agent leaves the
	// earlier pod's XDP link, tc programs and pinned maps on the node; the
	// README says how to remove them.
	//
	// +optional
	HostNetwork *bool `json:"hostNetwork,omitempty"`

	// OS is the operating system of the nodes the agent runs on.
	//
	// +optional
	// +kubebuilder:default=linux
	// +kubebuilder:validation:Enum=linux
	OS string `json:"os,omitempty"`

	// Volumes are added to the agent pod after the ones the operator sets up.
	// A name the operator uses (config, data, bpffs, debugfs, modules,
	// eve-log) is refused.
	//
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=16
	Volumes []corev1.Volume `json:"volumes,omitempty"`

	// VolumeMounts mount the volumes above into the Synapse container. Each
	// names a volume of spec.volumes and has an absolute mountPath that does
	// not equal, contain or sit inside a path the operator mounts. subPath and
	// subPathExpr are refused, since kubelet does not refresh such a mount.
	//
	// +optional
	// +listType=map
	// +listMapKey=mountPath
	// +kubebuilder:validation:MaxItems=16
	VolumeMounts []corev1.VolumeMount `json:"volumeMounts,omitempty"`

	// Logging configures the agent's own logs.
	//
	// +optional
	Logging *AgentLoggingSpec `json:"logging,omitempty"`

	// Platform connects the agent to the Gen0Sec platform.
	//
	// +optional
	Platform *AgentPlatformSpec `json:"platform,omitempty"`

	// Telemetry configures what the agent exports about itself.
	//
	// +optional
	Telemetry *AgentTelemetrySpec `json:"telemetry,omitempty"`

	// Capture configures the packet capture.
	//
	// +optional
	Capture *AgentCaptureSpec `json:"capture,omitempty"`

	// IDS configures the intrusion detection of the agent.
	//
	// +optional
	IDS *AgentIDSSpec `json:"ids,omitempty"`

	// EastWest configures what the agent learns about traffic between
	// workloads.
	//
	// +optional
	EastWest *AgentEastWestSpec `json:"eastWest,omitempty"`

	// Snippet runs Lua snippets from a ConfigMap in the flow phase. A snippet
	// Synapse cannot load is logged, and Synapse runs without snippets. Set
	// snippet.required in spec.config to make that a failed start instead.
	//
	// +optional
	Snippet *AgentSnippet `json:"snippet,omitempty"`

	// Config holds Synapse settings the fields above do not model, in the
	// shape of Synapse's own configuration file. A key that a field above or
	// the operator itself sets is refused, not overridden.
	//
	// +optional
	Config *runtime.RawExtension `json:"config,omitempty"`

	TagSelectors `json:",inline"`
}

// AgentTelemetrySpec configures what the agent exports about itself.
type AgentTelemetrySpec struct {
	// OTLP sets where the agent sends its telemetry. While it is set the
	// operator owns telemetry.otlp, and spec.config may not set it.
	//
	// +optional
	OTLP *AgentOTLPSpec `json:"otlp,omitempty"`
}

// AgentOTLPSpec is the OTLP exporter of the agent.
//
// +kubebuilder:validation:XValidation:rule="!has(self.headers) || has(self.endpoint)",message="headers needs endpoint"
// +kubebuilder:validation:XValidation:rule="!has(self.headers) || self.headers.all(h, self.headers.exists_one(o, o.name.lowerAscii() == h.name.lowerAscii()))",message="header names must be unique, whatever their case"
type AgentOTLPSpec struct {
	// Endpoint is the base URL of the collector.
	//
	// +kubebuilder:validation:MinLength=1
	// +optional
	Endpoint string `json:"endpoint,omitempty"`

	// Headers are sent with every export request.
	//
	// +kubebuilder:validation:MaxItems=16
	// +optional
	Headers []OTLPHeader `json:"headers,omitempty"`
}

// OTLPHeader is one header of an export request.
//
// +kubebuilder:validation:XValidation:rule="has(self.value) != has(self.valueFrom)",message="exactly one of value and valueFrom must be set"
type OTLPHeader struct {
	// Name is the header name.
	//
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	Name string `json:"name"`

	// Value is the header value, as written.
	//
	// +kubebuilder:validation:MinLength=1
	// +optional
	Value string `json:"value,omitempty"`

	// ValueFrom takes the header value from elsewhere.
	//
	// +optional
	ValueFrom *OTLPHeaderSource `json:"valueFrom,omitempty"`
}

// OTLPHeaderSource is where a header value comes from.
type OTLPHeaderSource struct {
	// SecretKeyRef names a Secret key, in the agent's namespace, that holds
	// the whole header value.
	SecretKeyRef SecretKeyReference `json:"secretKeyRef"`
}

// AgentPlatformSpec connects the agent to the Gen0Sec platform.
//
// +kubebuilder:validation:XValidation:rule="!has(self.policyEdges) || !has(self.policyEdges.enabled) || !self.policyEdges.enabled || (has(self.identity) && has(self.identity.enabled) && self.identity.enabled)",message="policyEdges.enabled needs identity.enabled: true"
type AgentPlatformSpec struct {
	// APIKeySecretRef names the Secret key holding the platform API key.
	//
	// +optional
	APIKeySecretRef *SecretKeyReference `json:"apiKeySecretRef,omitempty"`

	// Identity configures the identity the agent reports to the platform.
	//
	// +optional
	Identity *AgentIdentitySpec `json:"identity,omitempty"`

	// PolicyEdges configures the declared-edge allow-list the agent downloads
	// for east-west detection.
	//
	// +optional
	PolicyEdges *AgentPolicyEdgesSpec `json:"policyEdges,omitempty"`
}

// AgentPolicyEdgesSpec configures the declared-edge allow-list.
type AgentPolicyEdgesSpec struct {
	// Enabled turns the allow-list on. It needs spec.platform.identity.enabled
	// to be true. Empty leaves Synapse's default. When true, the operator
	// renders the download url https://api.gen0sec.com/v1 and a path under
	// /var/lib/synapse unless spec.config sets them. Setting
	// spec.config.platform.policy_edges.url or .path to "" leaves that key
	// out: with no url nothing is downloaded, with no path the feed has
	// nowhere to store the download and does not load.
	// Synapse starts the feed only with a platform API key
	// (spec.platform.apiKeySecretRef).
	//
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
}

// AgentIdentitySpec configures the identity the agent reports.
type AgentIdentitySpec struct {
	// Enabled turns the identity reporting on or off. Empty leaves Synapse's
	// default. When true, the operator renders the download url
	// https://api.gen0sec.com/v1 and a path under /var/lib/synapse unless
	// spec.config sets them. Setting spec.config.platform.identity.url or
	// .path to "" leaves that key out: with no url nothing is downloaded,
	// with no path the feed has nowhere to store the download and does not
	// load. Synapse starts the feed only with a platform API key
	// (spec.platform.apiKeySecretRef).
	//
	// +optional
	Enabled *bool `json:"enabled,omitempty"`

	// Cluster is the name the agent reports for this cluster.
	//
	// +optional
	Cluster string `json:"cluster,omitempty"`
}

// AgentCaptureSpec configures the packet capture.
type AgentCaptureSpec struct {
	// Interfaces are the network interfaces the agent captures on. Empty
	// leaves Synapse's default.
	//
	// +optional
	// +listType=set
	// +kubebuilder:validation:items:MinLength=1
	Interfaces []string `json:"interfaces,omitempty"`

	// CNI names the cluster network the agent observes pod traffic on, and
	// fills in the observer settings below for it. cilium observes the
	// cilium_vxlan tunnel device, so it fits Cilium's default VXLAN tunnel mode
	// only. With native routing or Geneve (cilium_geneve), leave it unset and
	// set observeInterfaces. bridge observes cni0 and every pod veth,
	// for flannel, kindnet and other veth-bridge CNIs. none, or empty, sets
	// nothing. A field below replaces the value the preset gives its key. The
	// tcx observer needs Linux 6.6 or newer.
	//
	// +optional
	// +kubebuilder:validation:Enum=cilium;bridge;none
	CNI string `json:"cni,omitempty"`

	// ObserveInterfaces are the devices the east-west observer attaches to.
	// It replaces the interfaces of the cni preset. The af_packet backend taps
	// only the first entry and ignores the rest.
	//
	// +optional
	// +listType=set
	// +kubebuilder:validation:items:MinLength=1
	ObserveInterfaces []string `json:"observeInterfaces,omitempty"`

	// ObserveEgressInterfaces are the devices the observer attaches to for
	// traffic that leaves the node. auto picks the default-route device. It
	// replaces the egress interfaces of the cni preset. Only the tcx backend
	// uses it. The af_packet backend ignores it.
	//
	// +optional
	// +listType=set
	// +kubebuilder:validation:items:MinLength=1
	ObserveEgressInterfaces []string `json:"observeEgressInterfaces,omitempty"`

	// ObserveMode is the capture backend of the observer: tcx, an in-kernel
	// observer, or af_packet, a portable tap. It replaces the mode of the cni
	// preset. af_packet taps only the first observeInterfaces entry. It
	// ignores observeEgressInterfaces and observePodVeths.
	//
	// +optional
	// +kubebuilder:validation:Enum=tcx;af_packet
	ObserveMode string `json:"observeMode,omitempty"`

	// ObservePodVeths also attaches the observer to every pod veth. Bridge
	// CNIs need it, because traffic between pods on one node bypasses the
	// bridge device. It replaces the value of the cni preset. Only the tcx
	// backend uses it. The af_packet backend ignores it.
	//
	// +optional
	ObservePodVeths *bool `json:"observePodVeths,omitempty"`
}

// AgentEastWestSpec configures the east-west settings of the agent.
type AgentEastWestSpec struct {
	// Baseline keeps the learned edge baseline in a file on the node, so it
	// survives a pod roll. With it set, east_west.baseline in spec.config is
	// refused.
	//
	// +optional
	Baseline *EdgeBaselineSpec `json:"baseline,omitempty"`

	// Detections switches the lateral-movement rules that Synapse 0.8.10 runs
	// by default. With enabled set, east_west.detections.enabled in
	// spec.config is refused. Synapse applies a change without a restart.
	//
	// +optional
	Detections *AgentDetectionsSpec `json:"detections,omitempty"`
}

// AgentDetectionsSpec configures the lateral-movement rules.
type AgentDetectionsSpec struct {
	// Enabled turns the built-in lateral-movement rules on or off. Unset
	// leaves Synapse's default, which is on, and the operator does not own
	// the key.
	//
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
}

// EdgeBaselineUDPSpec configures UDP edge learning of the baseline.
type EdgeBaselineUDPSpec struct {
	// Enabled learns UDP edges between home hosts, as well as TCP ones. It
	// takes effect only with the baseline enabled, and only at start.
	Enabled bool `json:"enabled"`
}

// EdgeBaselineSpec configures the learned edge baseline.
//
// +kubebuilder:validation:XValidation:rule="!has(self.hostPath) || self.enabled",message="hostPath is only for an enabled baseline"
// +kubebuilder:validation:XValidation:rule="!has(self.hostPath) || (self.hostPath.matches('^/var/lib/[^/]+(/[^/]+)*$') && !self.hostPath.split('/').exists(s, s == '.' || s == '..'))",message="hostPath must be an absolute path under /var/lib/, with a directory name and no empty, . or .. segment"
type EdgeBaselineSpec struct {
	// Enabled turns the baseline on. The operator then keeps its file on the
	// node.
	Enabled bool `json:"enabled"`

	// LearningSeconds is how long a node learns before it reports an edge as
	// new. Unset leaves Synapse's default.
	//
	// +optional
	// +kubebuilder:validation:Minimum=3600
	LearningSeconds *int64 `json:"learningSeconds,omitempty"`

	// NewEdgeTTLSeconds is how long an unseen edge stays new before it joins
	// the baseline. Unset leaves Synapse's default.
	//
	// +optional
	// +kubebuilder:validation:Minimum=60
	// +kubebuilder:validation:Maximum=604800
	NewEdgeTTLSeconds *int64 `json:"newEdgeTTLSeconds,omitempty"`

	// UDP turns on learning of UDP edges. Synapse keeps them in a second file
	// beside the baseline file, with .udp added to its name. Set, it needs
	// Synapse 0.8.11 or newer. Unset renders nothing.
	//
	// +optional
	UDP *EdgeBaselineUDPSpec `json:"udp,omitempty"`

	// HostPath is the node directory that holds the baseline file. Unset
	// means /var/lib/synapse-operator/agents/<namespace>/<name>. It is a
	// guard against accidents, not a security boundary: the agent pod is
	// privileged.
	//
	// +optional
	// +kubebuilder:validation:MaxLength=200
	HostPath string `json:"hostPath,omitempty"`

	// RemoveOnDelete removes the baseline file when the agent is deleted,
	// from the nodes that run one of its pods at that time. A node the agent
	// ran on earlier, and an earlier hostPath, keep their file. Unset or
	// false leaves the file, and the agent has no finalizer. The operator
	// needs to be allowed to use Jobs: without that, the file stays and the
	// delete goes through with a warning. The finalizer is released by the
	// operator only, so set this to false before turning the operator off.
	//
	// +optional
	RemoveOnDelete bool `json:"removeOnDelete,omitempty"`

	// CleanupTimeoutSeconds is how long a delete waits for the nodes to
	// remove the file. A node that has not by then, a node that is not ready
	// or gone, is skipped with a warning, and the delete goes on. Unset
	// means 300.
	//
	// +optional
	// +kubebuilder:validation:Minimum=10
	// +kubebuilder:validation:Maximum=3600
	CleanupTimeoutSeconds *int64 `json:"cleanupTimeoutSeconds,omitempty"`
}

// AgentLoggingSpec configures the agent's own logs and its EVE log.
type AgentLoggingSpec struct {
	// Level is the minimum severity logged. Empty leaves Synapse's default.
	//
	// +optional
	// +kubebuilder:validation:Enum=error;warn;info;debug;trace
	Level string `json:"level,omitempty"`

	// Eve writes Synapse's EVE log: alert, http and stats events as JSON
	// lines. Unset or disabled, nothing is written.
	//
	// +optional
	Eve *EveLogSpec `json:"eve,omitempty"`
}

// EveLogSpec configures where the EVE log goes.
//
// +kubebuilder:validation:XValidation:rule="!has(self.hostPath) || self.output == 'file'",message="hostPath is only for output file"
// +kubebuilder:validation:XValidation:rule="!has(self.hostPath) || (self.hostPath.matches('^/var/log/[^/]+(/[^/]+)*$') && !self.hostPath.split('/').exists(s, s == '.' || s == '..'))",message="hostPath must be an absolute path under /var/log/, with a directory name and no empty, . or .. segment"
type EveLogSpec struct {
	// Enabled turns the EVE log on.
	Enabled bool `json:"enabled"`

	// Output is where the log goes: the pod's stdout (the default), its
	// stderr, or a file on the node. stdout carries little else by default.
	// stderr carries Synapse's own logs and its block events. Filter on
	// event_type. Nothing rotates the file.
	//
	// +optional
	// +kubebuilder:default=stdout
	// +kubebuilder:validation:Enum=stdout;stderr;file
	Output string `json:"output,omitempty"`

	// HostPath is the node directory that holds eve.json when output is
	// file. Unset means /var/log/synapse. It is a guard against accidents,
	// not a security boundary: the agent pod is privileged.
	//
	// +optional
	// +kubebuilder:validation:MaxLength=200
	HostPath string `json:"hostPath,omitempty"`

	// EventTypes selects the events written. Empty means all of them.
	//
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=3
	// +kubebuilder:validation:items:Enum=alert;http;stats
	EventTypes []string `json:"eventTypes,omitempty"`
}

// AgentIDSSpec configures the intrusion detection of the agent.
//
// +kubebuilder:validation:XValidation:rule="!has(self.egress) || !self.egress || !has(self.enabled) || self.enabled",message="egress needs the IDS on: enabled must not be false"
type AgentIDSSpec struct {
	// Enabled turns the intrusion detection on or off. Empty means true.
	//
	// +optional
	Enabled *bool `json:"enabled,omitempty"`

	// EnforceBlock makes the agent block what it detects, not only report it.
	// Empty leaves Synapse's default.
	//
	// +optional
	EnforceBlock *bool `json:"enforceBlock,omitempty"`

	// Egress turns on the detection on traffic that leaves the node. The IDS
	// must be on. It needs a Synapse image built with the egress-ids feature.
	// The published image is not, so on that image this does nothing, and
	// Synapse does not report it. Synapse also ignores it when spec.config
	// sets network.interfaces; the EgressIDSApplied condition says so.
	//
	// +optional
	Egress bool `json:"egress,omitempty"`

	// HomeNet lists the CIDRs that count as the protected network. Empty
	// means the operator computes it from the cluster.
	//
	// +optional
	// +listType=set
	// +kubebuilder:validation:items:MinLength=1
	HomeNet []string `json:"homeNet,omitempty"`

	// Rules lists ConfigMaps and Secrets whose IDS rule files the agent loads
	// next to the default rules and the ones managed on the platform. The
	// operator copies each selected key into the agent's configuration
	// Secret. With the IDS on, a change to a rule reloads in the running pods
	// and rolls none of them; with it off, a change rolls every pod. At most
	// 256 files and 900 KiB of rules.
	//
	// +optional
	// +kubebuilder:validation:MaxItems=16
	Rules []AgentIDSRuleSource `json:"rules,omitempty"`
}

// AgentIDSRuleSource names a ConfigMap or a Secret in the agent's namespace
// that holds IDS rule files.
//
// +kubebuilder:validation:XValidation:rule="has(self.configMapRef) != has(self.secretRef)",message="set exactly one of configMapRef and secretRef"
type AgentIDSRuleSource struct {
	// ConfigMapRef names the ConfigMap that holds the rules.
	//
	// +optional
	ConfigMapRef *ObjectNameReference `json:"configMapRef,omitempty"`

	// SecretRef names the Secret that holds the rules.
	//
	// +optional
	SecretRef *ObjectNameReference `json:"secretRef,omitempty"`

	// Keys lists the keys to load, in order. A key the object lacks is an
	// error. Empty means every key that ends in ".rules".
	//
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=253
	Keys []string `json:"keys,omitempty"`
}

// ObjectNameReference names an object in the namespace of the resource that
// refers to it.
type ObjectNameReference struct {
	// Name is the name of the object.
	//
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
}

// SynapseAgentStatus is the observed state of a SynapseAgent.
type SynapseAgentStatus struct {
	// ObservedGeneration is the generation the status was computed from.
	//
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions describe the state of the agent.
	//
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// ConfigHash identifies the rendered configuration the pods are meant to
	// run.
	//
	// +optional
	ConfigHash string `json:"configHash,omitempty"`

	// ConfigCheck is the last finished configuration check. It is not set
	// while the check is off.
	//
	// +optional
	ConfigCheck *ConfigCheckStatus `json:"configCheck,omitempty"`

	// DesiredNumberScheduled is the number of nodes that should run an agent
	// pod.
	//
	// +optional
	DesiredNumberScheduled int32 `json:"desiredNumberScheduled,omitempty"`

	// CurrentNumberScheduled is the number of nodes running an agent pod.
	//
	// +optional
	CurrentNumberScheduled int32 `json:"currentNumberScheduled,omitempty"`

	// UpdatedNumberScheduled is the number of nodes running an agent pod of
	// the current template.
	//
	// +optional
	UpdatedNumberScheduled int32 `json:"updatedNumberScheduled,omitempty"`

	// NumberReady is the number of nodes whose agent pod is ready.
	//
	// +optional
	NumberReady int32 `json:"numberReady,omitempty"`

	// NumberAvailable is the number of nodes whose agent pod is available.
	//
	// +optional
	NumberAvailable int32 `json:"numberAvailable,omitempty"`

	// NumberMisscheduled is the number of nodes running an agent pod that
	// should not.
	//
	// +optional
	NumberMisscheduled int32 `json:"numberMisscheduled,omitempty"`
}

func init() {
	SchemeBuilder.Register(&SynapseAgent{}, &SynapseAgentList{})
}
