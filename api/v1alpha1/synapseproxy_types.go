package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// SynapseProxy is a Synapse reverse proxy run by the operator. The operator
// renders its configuration and creates the Deployment and Service for it.
//
// The name is capped below the 63-character limit of a Service name to leave
// room for the suffixes of the objects derived from it.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:subresource:scale:specpath=.spec.replicas,statuspath=.status.replicas,selectorpath=.status.selector
// +kubebuilder:resource:shortName=synproxy,categories=synapse
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].reason`
// +kubebuilder:printcolumn:name="Desired",type=integer,JSONPath=`.spec.replicas`
// +kubebuilder:printcolumn:name="Available",type=integer,JSONPath=`.status.readyReplicas`
// +kubebuilder:printcolumn:name="Address",type=string,JSONPath=`.status.addresses[0]`
// +kubebuilder:printcolumn:name="Image",type=string,JSONPath=`.spec.image`,priority=1
// +kubebuilder:printcolumn:name="Config",type=string,JSONPath=`.status.configHash`,priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.size() <= 48",message="metadata.name must be at most 48 characters"
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z]([-a-z0-9]*[a-z0-9])?$')",message="metadata.name must be a DNS-1035 label: lower-case letters, digits and '-', starting with a letter"
type SynapseProxy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the desired state of the proxy.
	Spec   SynapseProxySpec   `json:"spec"`
	Status SynapseProxyStatus `json:"status,omitempty"`
}

// SynapseProxyList is a list of SynapseProxy.
//
// +kubebuilder:object:root=true
type SynapseProxyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SynapseProxy `json:"items"`
}

// SynapseProxySpec is the desired state of a SynapseProxy.
//
// +kubebuilder:validation:XValidation:rule="!has(self.hostNetwork) || !self.hostNetwork || !has(self.service) || !has(self.service.type) || self.service.type == 'ClusterIP'",message="hostNetwork needs a Service of type ClusterIP: the pods are reached on the node's own ports"
// +kubebuilder:validation:XValidation:rule="!has(self.responsePages) || !has(self.responsePages.allowTenantConfigMaps) || !self.responsePages.allowTenantConfigMaps || (has(self.configCheck) && has(self.configCheck.routes) && self.configCheck.routes && (!has(self.configCheck.policy) || self.configCheck.policy != 'Off'))",message="allowTenantConfigMaps needs configCheck.routes: true and a policy other than Off"
// +kubebuilder:validation:XValidation:rule="!has(self.captcha) || self.captcha.provider != 'gen0sec' || has(self.captcha.siteKey) || has(self.captcha.siteKeySecretRef) || has(self.captcha.secretKeySecretRef) || has(self.captcha.jwtSecretSecretRef) || (has(self.platform) && has(self.platform.apiKeySecretRef))",message="captcha provider gen0sec without keys needs spec.platform.apiKeySecretRef"
type SynapseProxySpec struct {
	// Image is the Synapse container image, tag or digest included. It has
	// to be Synapse 0.8.9 or newer: older releases do not read the listeners
	// this resource renders, and would start without binding any.
	//
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`

	// ImagePullSecrets are the Secrets used to pull Image.
	//
	// +optional
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`

	// Replicas is the number of proxy pods.
	//
	// +optional
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=0
	Replicas *int32 `json:"replicas,omitempty"`

	// Resources are the compute resources of the proxy container.
	//
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`

	// NodeSelector restricts the nodes the proxy pods may run on.
	//
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// Tolerations are the taints the proxy pods tolerate.
	//
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`

	// Affinity is the scheduling affinity of the proxy pods.
	//
	// +optional
	Affinity *corev1.Affinity `json:"affinity,omitempty"`

	// Service describes the Service in front of the proxy. Its ports follow
	// Listeners.
	//
	// +optional
	Service *ProxyServiceSpec `json:"service,omitempty"`

	// HostNetwork runs the proxy pods in the network namespace of their node,
	// so each listener binds that node's own port. It is for the edge that
	// takes traffic on the node's public address, as a DaemonSet with
	// hostNetwork did: traffic that reaches a node's address goes to a real
	// socket on the host, not through the cluster's host-port rules.
	//
	// A node can run one pod per listener port, and a pod is not started on a
	// node where a listener's port is taken (by another proxy, say). A rollout
	// replaces pods in place, one at a time, because a new pod cannot start
	// beside the old one on the same node. Synapse's internal services bind
	// the node's loopback, so a node runs one such proxy at a time; give a
	// second its own port in spec.config (proxy.internal_services.port).
	// The Service stays in front of the pods for traffic from inside the cluster
	// and has to be of type ClusterIP.
	//
	// +optional
	HostNetwork bool `json:"hostNetwork,omitempty"`

	// Listeners are the endpoints the proxy binds. Order matters: an
	// HTTP-to-HTTPS redirect targets the first TLS listener. At least one
	// HTTP listener is required, because the health probes use it.
	//
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:XValidation:rule="self.all(l, self.exists_one(m, m.port == l.port))",message="listener ports must be unique"
	// +kubebuilder:validation:XValidation:rule="self.exists(l, l.protocol == 'HTTP')",message="at least one HTTP listener is required"
	Listeners []Listener `json:"listeners"`

	// TLS configures TLS termination on the TLS listeners.
	//
	// +optional
	TLS *TLSSpec `json:"tls,omitempty"`

	// TrustedProxies are the CIDRs of the load balancers and proxies in front
	// of this one. Only from these sources are the forwarded-for headers
	// believed.
	//
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:MinLength=1
	TrustedProxies []string `json:"trustedProxies,omitempty"`

	// ClientIPHeader names a request header that carries the client's address
	// alone, set by a balancer or CDN in front of the proxy (CF-Connecting-IP,
	// True-Client-IP, X-Real-IP). It takes Synapse 0.8.11 or newer, which no
	// longer believes those headers unless one is named here. The header is
	// believed only when the connecting peer is in trustedProxies, it appears
	// once and its value is one IP address; otherwise the X-Forwarded-For
	// chain decides. Set it only when every trusted proxy in front overwrites
	// that header: one that passes it through lets a client choose its own
	// address. It must be a valid HTTP header name, and X-Forwarded-For is
	// refused.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	ClientIPHeader string `json:"clientIPHeader,omitempty"`

	// TLSHandshakeTimeoutMs bounds how long a TLS handshake on a terminating
	// listener may take, in milliseconds. A client that stalls longer is
	// closed. It takes Synapse 0.8.11 or newer. Empty leaves Synapse's default
	// of 10000.
	//
	// +optional
	// +kubebuilder:validation:Minimum=100
	// +kubebuilder:validation:Maximum=60000
	TLSHandshakeTimeoutMs *int32 `json:"tlsHandshakeTimeoutMs,omitempty"`

	// ProxyProtocol makes the proxy read a PROXY protocol header (v1 or v2) at
	// the start of every connection, before the TLS handshake. Turn it on when
	// a layer 4 load balancer in front of the proxy sends one, so the proxy
	// sees the client's address and not the balancer's. What the proxy does
	// with a connection that has no header is Synapse's behavior, not
	// something this field promises.
	//
	// +optional
	ProxyProtocol *ProxyProtocolSpec `json:"proxyProtocol,omitempty"`

	// Server tunes the embedded pingora server.
	//
	// +optional
	Server *ProxyServerSpec `json:"server,omitempty"`

	// Snippet runs Lua snippets from a ConfigMap in the access phase, the
	// flow phase or both. A snippet Synapse cannot load is logged, and
	// Synapse runs without snippets. Set snippet.required in spec.config to
	// make that a failed start instead. A snippet is code that runs in a
	// proxy that handles all its traffic and its secrets: only users who may
	// change the proxy itself should be able to edit the ConfigMap.
	//
	// +optional
	Snippet *ProxySnippet `json:"snippet,omitempty"`

	// Logging configures the proxy's own logs.
	//
	// +optional
	Logging *LoggingSpec `json:"logging,omitempty"`

	// ConfigCheck sets whether Synapse checks a configuration before the
	// running pods are given it. Unset is IfPossible.
	//
	// +optional
	ConfigCheck *ConfigCheckSpec `json:"configCheck,omitempty"`

	// Platform connects the proxy to the Gen0Sec platform.
	//
	// +optional
	Platform *PlatformSpec `json:"platform,omitempty"`

	// UpstreamTLS is how the proxy checks the certificates of back-ends it
	// reaches over TLS, for every route that does not say otherwise.
	//
	// +optional
	UpstreamTLS *UpstreamTLSSpec `json:"upstreamTLS,omitempty"`

	// HSTS makes the proxy send Strict-Transport-Security on responses to
	// TLS clients, for every host that does not say otherwise. The
	// synapse.gen0sec.com/hsts annotations of an Ingress or HTTPRoute
	// replace it for their hosts.
	//
	// +optional
	HSTS *HSTSSpec `json:"hsts,omitempty"`

	// RouteDefaults are the route switches of every route the proxy serves
	// that does not say otherwise. The synapse.gen0sec.com/forwarded-for and
	// circuit-breaker annotations of an Ingress or HTTPRoute replace them.
	//
	// +optional
	RouteDefaults *RouteDefaultsSpec `json:"routeDefaults,omitempty"`

	// ResponsePages replaces the pages Synapse sends for a block, a
	// challenge, a rate limit and an error, for every host. The templates
	// come from a ConfigMap; the operator checks them with the proxy's own
	// image before the proxy serves them. It takes Synapse 0.8.10 or newer.
	//
	// +optional
	ResponsePages *ResponsePagesSpec `json:"responsePages,omitempty"`

	// HostOwnership decides who owns a host name among the namespaces whose
	// Ingresses this proxy serves. With Namespace, a host goes to the
	// namespace whose Ingress named it first, and another namespace's use of
	// it is refused. With None, namespaces share hosts as they did before
	// ownership existed: any Ingress may add routes to any host.
	//
	// +optional
	// +kubebuilder:default=Namespace
	// +kubebuilder:validation:Enum=Namespace;None
	HostOwnership string `json:"hostOwnership,omitempty"`

	// GatewayHSTSDelegation lets an HTTPRoute attached to a Gateway of this
	// proxy set the HSTS of a host that the Gateway's namespace owns, from
	// any namespace the Gateway admits. Off, the default, only the owner
	// namespace's own objects set a host's HSTS. On, every namespace that may
	// attach a route to the Gateway can set, or turn off, the HSTS of that
	// Gateway's hosts, which is a risk across tenants.
	//
	// +optional
	GatewayHSTSDelegation bool `json:"gatewayHSTSDelegation,omitempty"`

	// Config holds Synapse settings the fields above do not model, in the
	// shape of Synapse's own configuration file. A key that a field above or
	// the operator itself sets is refused, not overridden.
	//
	// +optional
	Config *runtime.RawExtension `json:"config,omitempty"`

	TagSelectors `json:",inline"`

	// Telemetry configures what the proxy exports about itself.
	//
	// +optional
	Telemetry *ProxyTelemetrySpec `json:"telemetry,omitempty"`

	// Captcha sets the provider and the keys of the captcha challenge. While
	// it is set the operator owns proxy.captcha.enabled, provider, site_key,
	// secret_key, jwt_secret, secret_key_file and jwt_secret_file, and
	// spec.config may not set them. With captcha.baseURL it owns base_url too.
	//
	// +optional
	Captcha *ProxyCaptchaSpec `json:"captcha,omitempty"`

	// Volumes are added to the proxy pod after the operator's own.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=16
	Volumes []corev1.Volume `json:"volumes,omitempty"`

	// VolumeMounts mount spec.volumes in the Synapse container.
	// +optional
	// +listType=map
	// +listMapKey=mountPath
	// +kubebuilder:validation:MaxItems=16
	VolumeMounts []corev1.VolumeMount `json:"volumeMounts,omitempty"`
}

// ProxyTelemetrySpec configures what the proxy exports about itself.
type ProxyTelemetrySpec struct {
	// OTLP sets where the proxy sends its telemetry. While it is set the
	// operator owns telemetry.otlp, and spec.config may not set it.
	//
	// +optional
	OTLP *OTLPSpec `json:"otlp,omitempty"`
}

// ProxyCaptchaSpec configures the captcha challenge. Synapse needs the site
// key, the secret key and the JWT secret. For gen0sec, all three MAY be left
// out: Synapse then fetches them with the key in spec.platform.apiKeySecretRef.
//
// +kubebuilder:validation:XValidation:rule="self.provider == 'gen0sec' || has(self.siteKey) != has(self.siteKeySecretRef)",message="exactly one of siteKey and siteKeySecretRef must be set"
// +kubebuilder:validation:XValidation:rule="self.provider == 'gen0sec' || has(self.secretKeySecretRef)",message="secretKeySecretRef is required unless provider is gen0sec"
// +kubebuilder:validation:XValidation:rule="self.provider == 'gen0sec' || has(self.jwtSecretSecretRef)",message="jwtSecretSecretRef is required unless provider is gen0sec"
// +kubebuilder:validation:XValidation:rule="self.provider != 'gen0sec' || (!has(self.siteKey) && !has(self.siteKeySecretRef) && !has(self.secretKeySecretRef) && !has(self.jwtSecretSecretRef)) || (has(self.siteKey) != has(self.siteKeySecretRef) && has(self.secretKeySecretRef) && has(self.jwtSecretSecretRef))",message="provider gen0sec takes all three keys or none: one of siteKey and siteKeySecretRef, plus secretKeySecretRef and jwtSecretSecretRef"
// +kubebuilder:validation:XValidation:rule="self.provider == 'gen0sec' || !has(self.baseURL)",message="baseURL is only for provider gen0sec"
type ProxyCaptchaSpec struct {
	// Provider is the captcha service that issued the keys. It has no
	// default: Synapse falls back to hcaptcha for a name it does not know.
	// gen0sec needs Synapse 0.8.12 or newer.
	//
	// +kubebuilder:validation:Enum=hcaptcha;recaptcha;turnstile;prosopo;gen0sec
	Provider string `json:"provider"`

	// SiteKey is the provider's public key, which every challenge page shows.
	//
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	// +optional
	SiteKey string `json:"siteKey,omitempty"`

	// SiteKeySecretRef reads the site key from a Secret instead.
	//
	// +optional
	SiteKeySecretRef *SecretKeyReference `json:"siteKeySecretRef,omitempty"`

	// SecretKeySecretRef is the provider's secret key, which verifies an
	// answer. Required unless provider is gen0sec.
	//
	// +optional
	SecretKeySecretRef *SecretKeyReference `json:"secretKeySecretRef,omitempty"`

	// JWTSecretSecretRef is the secret that signs the token of a visitor who
	// solved the captcha. It MUST be at least 32 characters. Required unless
	// provider is gen0sec.
	//
	// +optional
	JWTSecretSecretRef *SecretKeyReference `json:"jwtSecretSecretRef,omitempty"`

	// BaseURL is the gen0sec captcha service, for provider gen0sec only.
	// Visitors load the widget from it, so they MUST be able to reach it. It
	// is an https URL, or http on localhost or a loopback address, without
	// userinfo, query or fragment. While it is set, spec.config may not set
	// proxy.captcha.base_url. Unset, Synapse uses
	// https://challenge.gen0sec.com with your keys, and the address the
	// platform sends with the keys it fetches.
	//
	// +kubebuilder:validation:MaxLength=2048
	// +kubebuilder:validation:XValidation:rule=`self.matches(r'^(https://([A-Za-z0-9._-]+|\[[0-9A-Fa-f:.]+\])|http://(localhost|127(\.[0-9]{1,3}){3}|\[::1\]))(:[0-9]{1,5})?(/[^?#\s]*)?$')`,message="baseURL must be an https URL, or http on localhost or a loopback address, without userinfo, query or fragment"
	// +optional
	BaseURL string `json:"baseURL,omitempty"`
}

// ProxyServiceSpec describes the Service in front of the proxy.
//
// +kubebuilder:validation:XValidation:rule="!has(self.externalTrafficPolicy) || (has(self.type) && self.type != 'ClusterIP')",message="externalTrafficPolicy needs type NodePort or LoadBalancer"
type ProxyServiceSpec struct {
	// Type is the Service type. Empty means ClusterIP.
	//
	// +optional
	// +kubebuilder:validation:Enum=ClusterIP;NodePort;LoadBalancer
	Type corev1.ServiceType `json:"type,omitempty"`

	// Annotations are added to the Service.
	//
	// +optional
	Annotations map[string]string `json:"annotations,omitempty"`

	// ExternalTrafficPolicy is Local to keep the client source address, or
	// Cluster. It applies to NodePort and LoadBalancer Services only.
	//
	// +optional
	// +kubebuilder:validation:Enum=Cluster;Local
	ExternalTrafficPolicy corev1.ServiceExternalTrafficPolicy `json:"externalTrafficPolicy,omitempty"`
}

// Listener is one endpoint the proxy binds.
type Listener struct {
	// Name identifies the listener. It is also the name of the container and
	// Service port, hence the port-name length limit.
	//
	// +kubebuilder:validation:MaxLength=15
	// +kubebuilder:validation:Pattern=`^[a-z]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// Port is the port the Service exposes for this listener.
	//
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`

	// Protocol is HTTP for plaintext, or TLS for a listener that terminates
	// or passes through TLS.
	//
	// +kubebuilder:validation:Enum=HTTP;TLS
	Protocol string `json:"protocol"`

	// TCPMSS caps the TCP MSS of the connections this listener accepts, in
	// both directions. It only lowers: a client that offers less keeps it.
	// Synapse enforces it in a TC stage of its BPF firewall, so it needs
	// Synapse 0.8.9 or newer with firewall.mode auto or xdp, on Linux. Where
	// no stage is attached (none, nftables, iptables) it has no effect, and
	// Synapse logs an error and serves anyway. The listener's address selects
	// the packets, so every host served on the listener is clamped. Empty
	// leaves the MSS alone.
	//
	// +optional
	// +kubebuilder:validation:Minimum=88
	// +kubebuilder:validation:Maximum=32767
	TCPMSS *int32 `json:"tcpMSS,omitempty"`
}

// TLSSpec configures TLS termination.
type TLSSpec struct {
	// Grade selects the protocol versions and cipher suites offered. Empty
	// leaves Synapse's default.
	//
	// +optional
	// +kubebuilder:validation:Enum=high;medium
	Grade string `json:"grade,omitempty"`
}

// ProxyProtocolSpec configures the PROXY protocol on the proxy's listeners.
type ProxyProtocolSpec struct {
	// Enabled makes the proxy read a PROXY protocol header at the start of a
	// connection.
	Enabled bool `json:"enabled"`

	// TimeoutMs is how long the proxy waits for the header, in milliseconds.
	// Empty leaves Synapse's default.
	//
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=60000
	TimeoutMs *int32 `json:"timeoutMs,omitempty"`

	// TrustedSources are the peers whose PROXY protocol header the proxy
	// accepts: IP addresses or CIDRs. Synapse 0.8.11 and newer ignores the
	// header from every other peer, and with an empty list from all of them,
	// so the proxy then sees the load balancer's address. Set the addresses
	// of the load balancers that sit in front of the proxy. Setting it needs
	// enabled. The list is not taken from trustedProxies: that one names the
	// layer 7 hops that forward a client address, this one the layer 4 peers
	// that send the header.
	// An entry with prefix length 0 (0.0.0.0/0 or ::/0) is accepted but trusts
	// every peer, so any client can forge its address: the proxy reports it in
	// the ProxyProtocolTrusted condition and a ProxyProtocolTrustsAll event.
	//
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:MinLength=1
	TrustedSources []string `json:"trustedSources,omitempty"`
}

// ProxyServerSpec tunes the embedded pingora server (proxy.server in Synapse).
// Synapse reads these at start, so a change rolls the pods. Every field is
// optional, and an unset one leaves Synapse's default.
type ProxyServerSpec struct {
	// Threads is how many request threads the listening service runs: an
	// integer from 1 to 1024, or "auto" for the CPUs available to the
	// process, which follows the container's CPU limit. A value above the CPU
	// count is allowed; Synapse warns. Unset: when the container requests CPU
	// and sets no CPU limit, the operator renders the request rounded up
	// (500m gives 1); otherwise nothing is rendered and Synapse uses "auto".
	//
	// +optional
	// +kubebuilder:validation:XValidation:rule="type(self) == int ? (self >= 1 && self <= 1024) : self == 'auto'",message="threads must be an integer from 1 to 1024, or \"auto\""
	Threads *intstr.IntOrString `json:"threads,omitempty"`

	// WorkStealing lets a service thread run the tasks of another. Unset
	// leaves Synapse's default: true before 0.8.11, false from 0.8.11.
	//
	// +optional
	WorkStealing *bool `json:"workStealing,omitempty"`

	// UpstreamKeepalivePoolSize is how many idle upstream connections are
	// kept for reuse. Unset leaves Synapse's default (128).
	//
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65536
	UpstreamKeepalivePoolSize *int32 `json:"upstreamKeepalivePoolSize,omitempty"`

	// ListenerTasksPerFD is how many accept tasks run per listening socket.
	// Unset leaves Synapse's default (1).
	//
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=64
	ListenerTasksPerFD *int32 `json:"listenerTasksPerFD,omitempty"`
}

// LoggingSpec configures the proxy's own logs.
type LoggingSpec struct {
	// Level is the minimum severity logged. Empty leaves Synapse's default.
	//
	// +optional
	// +kubebuilder:validation:Enum=error;warn;info;debug;trace
	Level string `json:"level,omitempty"`

	// RedactQueryParams lists the query parameter names whose values are
	// logged as [REDACTED], compared case-insensitively. Unset keeps Synapse's
	// built-in list (api_key, token, password, secret, signature, session and
	// similar). A list replaces the built-in one, and an empty list turns
	// masking off. It takes Synapse 0.8.11 or newer.
	//
	// +optional
	// +kubebuilder:validation:MaxItems=256
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=256
	RedactQueryParams *[]string `json:"redactQueryParams,omitempty"`

	// AccessLog samples the access-log records the local sinks write.
	//
	// +optional
	AccessLog *AccessLogSpec `json:"accessLog,omitempty"`
}

// AccessLogSpec samples the access log on the local sinks: stdout, the log
// file, syslog and CEF. It does not touch what goes to the platform. Synapse
// reads it at start. It takes Synapse 0.8.11 or newer.
type AccessLogSpec struct {
	// SampleRate is the share of records written, as a decimal from 0 to 1
	// ("0.1" keeps one in ten). Empty leaves Synapse's default of 1, which
	// writes every record.
	//
	// +optional
	// +kubebuilder:validation:MaxLength=32
	// +kubebuilder:validation:Pattern=`^([0-9]+(\.[0-9]+)?|\.[0-9]+)$`
	SampleRate string `json:"sampleRate,omitempty"`

	// AlwaysKeepErrors writes every record with a status of 400 to 599
	// whatever the sample rate. Empty leaves Synapse's default, true.
	//
	// +optional
	AlwaysKeepErrors *bool `json:"alwaysKeepErrors,omitempty"`
}

// PlatformSpec connects the proxy to the Gen0Sec platform.
type PlatformSpec struct {
	// APIKeySecretRef names the Secret key holding the platform API key.
	//
	// +optional
	APIKeySecretRef *SecretKeyReference `json:"apiKeySecretRef,omitempty"`
}

// SecretKeyReference names one key of a Secret in the same namespace.
type SecretKeyReference struct {
	// Name is the name of the Secret.
	//
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`

	// Key is the key within the Secret.
	//
	// +kubebuilder:validation:MinLength=1
	Key string `json:"key"`
}

// UpstreamTLSSpec is the proxy-wide default for TLS to back-ends. An Ingress
// or HTTPRoute annotation for one route overrides it.
type UpstreamTLSSpec struct {
	// Verify says whether back-end certificates are checked. Unset leaves
	// it to Synapse, which checks them.
	//
	// +optional
	Verify *bool `json:"verify,omitempty"`

	// CASecretRef names the Secret key, in the namespace of the proxy, that
	// holds the PEM certificates a back-end's certificate is checked against.
	// Without it they are checked against the system roots.
	//
	// +optional
	CASecretRef *CASecretReference `json:"caSecretRef,omitempty"`
}

// RouteDefaultsSpec is the proxy-wide setting of the route switches. An unset
// field leaves Synapse's own default, which is on.
type RouteDefaultsSpec struct {
	// ForwardedFor false makes the proxy leave the X-Forwarded-For a client
	// sends as it is, instead of adding the client's address to it. The
	// origin then sees what the client chose to send. Synapse's WAF and
	// access log still read the header. It takes Synapse 0.8.10 or newer.
	//
	// +optional
	ForwardedFor *bool `json:"forwardedFor,omitempty"`

	// CircuitBreaker false turns the circuit breaker off. It takes Synapse
	// 0.8.10 or newer.
	//
	// +optional
	CircuitBreaker *bool `json:"circuitBreaker,omitempty"`

	// PassiveHealth sets how a server that keeps failing to connect is
	// passed over, for every route. Unset, Synapse's own default holds: 3
	// connect failures in a row, then 30 seconds out. It takes Synapse
	// 0.8.11 or newer.
	//
	// +optional
	PassiveHealth *PassiveHealthSpec `json:"passiveHealth,omitempty"`
}

// PassiveHealthSpec is the proxy-wide passive health of the back-end servers.
// An unset field leaves Synapse's own default.
type PassiveHealthSpec struct {
	// MaxConnectFailures is how many connect failures in a row pass a
	// server over. 0 turns passive health off.
	//
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxConnectFailures *int32 `json:"maxConnectFailures,omitempty"`

	// EjectionSeconds is how long a passed-over server is skipped, in seconds.
	// Synapse refuses more than a day.
	//
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=86400
	// +optional
	EjectionSeconds *int32 `json:"ejectionSeconds,omitempty"`
}

// HSTSSpec is the proxy-wide Strict-Transport-Security policy.
//
// +kubebuilder:validation:XValidation:rule="!has(self.preload) || !self.preload || (self.maxAgeSeconds >= 31536000 && has(self.includeSubdomains) && self.includeSubdomains)",message="preload needs maxAgeSeconds of at least 31536000 (one year) and includeSubdomains: true"
type HSTSSpec struct {
	// MaxAgeSeconds is how long a browser remembers the host is HTTPS-only.
	//
	// +kubebuilder:validation:Minimum=1
	MaxAgeSeconds int64 `json:"maxAgeSeconds"`

	// IncludeSubdomains applies the policy to every subdomain too.
	//
	// +optional
	IncludeSubdomains bool `json:"includeSubdomains,omitempty"`

	// Preload asks for the host to be added to the browsers' preload lists.
	// That is hard to undo.
	//
	// +optional
	Preload bool `json:"preload,omitempty"`
}

// ResponsePagesSpec names the ConfigMap that holds the page templates and
// says which key serves which page.
//
// +kubebuilder:validation:XValidation:rule="has(self.block) || has(self.deny) || has(self.challenge) || has(self.challengeFailed) || has(self.rateLimited) || has(self.error) || has(self.requestError) || (has(self.sets) && size(self.sets) > 0)",message="set at least one page"
type ResponsePagesSpec struct {
	// ConfigMapRef names the ConfigMap, in the namespace of the proxy, that
	// holds the templates. A template is at most 256 KiB, and all of them
	// together at most 256 KiB.
	ConfigMapRef ObjectNameReference `json:"configMapRef"`

	// Block is the page of a request the WAF blocks.
	//
	// +optional
	Block *ResponsePage `json:"block,omitempty"`

	// Deny is the page of a request an access rule denies.
	//
	// +optional
	Deny *ResponsePage `json:"deny,omitempty"`

	// Challenge is the CAPTCHA page. Its templates MUST call captcha_form()
	// exactly once.
	//
	// +optional
	Challenge *ResponsePage `json:"challenge,omitempty"`

	// ChallengeFailed is the page of a failed CAPTCHA answer. Its templates
	// MAY call captcha_form() once.
	//
	// +optional
	ChallengeFailed *ResponsePage `json:"challengeFailed,omitempty"`

	// RateLimited is the page of a request over a rate limit.
	//
	// +optional
	RateLimited *ResponsePage `json:"rateLimited,omitempty"`

	// Error is the page of an error the proxy raises, such as a back-end
	// that does not answer.
	//
	// +optional
	Error *ResponsePage `json:"error,omitempty"`

	// RequestError is the page of a request the proxy refuses as malformed.
	//
	// +optional
	RequestError *ResponsePage `json:"requestError,omitempty"`

	// Sets are named page sets that a host can choose with the annotation
	// synapse.gen0sec.com/response-pages. A set reads its templates from
	// the same ConfigMap and overrides only the pages it defines. The other
	// pages of the host stay the pages above.
	//
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=16
	Sets []ResponsePageSet `json:"sets,omitempty"`

	// AllowTenantConfigMaps lets a route name a ConfigMap of its own
	// namespace with the annotation
	// synapse.gen0sec.com/response-pages-configmap. Its templates are read
	// from the fixed keys <page>.<html|json|txt> (block, deny, challenge,
	// challenge_failed, rate_limited, error, request_error), at most 64 KiB
	// in all. Synapse checks each set in a Job of its own, and a set is used
	// only once that check has passed, whatever the policy. It needs
	// spec.configCheck.routes: true and a policy other than Off.
	//
	// +optional
	AllowTenantConfigMaps bool `json:"allowTenantConfigMaps,omitempty"`
}

// ResponsePageSet is a named set of pages.
//
// +kubebuilder:validation:XValidation:rule="has(self.block) || has(self.deny) || has(self.challenge) || has(self.challengeFailed) || has(self.rateLimited) || has(self.error) || has(self.requestError)",message="set at least one page"
type ResponsePageSet struct {
	// Name is the value of the annotation that chooses the set.
	//
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// Block is the page of a request the WAF blocks.
	//
	// +optional
	Block *ResponsePage `json:"block,omitempty"`

	// Deny is the page of a request an access rule denies.
	//
	// +optional
	Deny *ResponsePage `json:"deny,omitempty"`

	// Challenge is the CAPTCHA page. Its templates MUST call captcha_form()
	// exactly once.
	//
	// +optional
	Challenge *ResponsePage `json:"challenge,omitempty"`

	// ChallengeFailed is the page of a failed CAPTCHA answer. Its templates
	// MAY call captcha_form() once.
	//
	// +optional
	ChallengeFailed *ResponsePage `json:"challengeFailed,omitempty"`

	// RateLimited is the page of a request over a rate limit.
	//
	// +optional
	RateLimited *ResponsePage `json:"rateLimited,omitempty"`

	// Error is the page of an error the proxy raises.
	//
	// +optional
	Error *ResponsePage `json:"error,omitempty"`

	// RequestError is the page of a request the proxy refuses as malformed.
	//
	// +optional
	RequestError *ResponsePage `json:"requestError,omitempty"`
}

// ResponsePage is one page. A format with no key is served from Synapse's
// built-in page.
//
// +kubebuilder:validation:XValidation:rule="has(self.html) || has(self.json) || has(self.text) || has(self.csp) || (has(self.disableCSP) && self.disableCSP)",message="set at least one of html, json, text, csp and disableCSP"
// +kubebuilder:validation:XValidation:rule="!has(self.csp) || !has(self.disableCSP) || !self.disableCSP",message="csp and disableCSP are mutually exclusive"
type ResponsePage struct {
	// HTML is the key of the HTML template.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	HTML string `json:"html,omitempty"`

	// JSON is the key of the JSON template.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	JSON string `json:"json,omitempty"`

	// Text is the key of the plain-text template.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Text string `json:"text,omitempty"`

	// CSP is the Content-Security-Policy of the page, in place of Synapse's
	// own. {nonce} stands for the page's nonce. It is printable ASCII, at
	// most 4096 bytes.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=4096
	// +kubebuilder:validation:Pattern=`^[ -~]+$`
	CSP string `json:"csp,omitempty"`

	// DisableCSP sends no Content-Security-Policy on the page.
	//
	// +optional
	DisableCSP bool `json:"disableCSP,omitempty"`
}

// CASecretReference names one key of a Secret in the same namespace that
// holds a CA bundle.
type CASecretReference struct {
	// Name is the name of the Secret.
	//
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`

	// Key is the key within the Secret.
	//
	// +optional
	// +kubebuilder:default=ca.crt
	// +kubebuilder:validation:MinLength=1
	Key string `json:"key,omitempty"`
}

// SynapseProxyStatus is the observed state of a SynapseProxy.
type SynapseProxyStatus struct {
	// ObservedGeneration is the generation the status was computed from.
	//
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions describe the state of the proxy.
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

	// RoutesCheck is the last finished check of a routes change. It is only
	// set while spec.configCheck.routes is true.
	//
	// +optional
	RoutesCheck *RoutesCheckStatus `json:"routesCheck,omitempty"`

	// Replicas is the number of proxy pods.
	//
	// +optional
	Replicas int32 `json:"replicas,omitempty"`

	// ReadyReplicas is the number of proxy pods that are ready.
	//
	// +optional
	ReadyReplicas int32 `json:"readyReplicas,omitempty"`

	// UpdatedReplicas is the number of proxy pods running the current
	// configuration and image.
	//
	// +optional
	UpdatedReplicas int32 `json:"updatedReplicas,omitempty"`

	// Selector is the label selector of the proxy pods, in the string form
	// the scale subresource expects.
	//
	// +optional
	Selector string `json:"selector,omitempty"`

	// Addresses are the addresses the proxy is reachable on.
	//
	// +optional
	Addresses []string `json:"addresses,omitempty"`
}

func init() {
	SchemeBuilder.Register(&SynapseProxy{}, &SynapseProxyList{})
}
