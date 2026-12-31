package v1alpha1

// ConfigCheckPolicy says what a configuration check decides.
//
// +kubebuilder:validation:Enum=IfPossible;Required;Off
type ConfigCheckPolicy string

const (
	// ConfigCheckIfPossible holds back a configuration that Synapse refuses.
	// When the check cannot run, the configuration is applied, unless the API
	// server refused the check Job.
	ConfigCheckIfPossible ConfigCheckPolicy = "IfPossible"
	// ConfigCheckRequired holds back a configuration until a check has passed.
	ConfigCheckRequired ConfigCheckPolicy = "Required"
	// ConfigCheckOff applies a configuration without checking it.
	ConfigCheckOff ConfigCheckPolicy = "Off"
)

// ConfigCheckSpec sets whether a configuration is checked by Synapse itself
// before the running pods are given it.
type ConfigCheckSpec struct {
	// Policy is IfPossible, Required or Off. The check runs `synapse
	// --check-config` in a Job with spec.image, so that the verdict is the
	// one the pods would reach.
	//
	// +kubebuilder:default=IfPossible
	// +optional
	Policy ConfigCheckPolicy `json:"policy,omitempty"`

	// Routes also checks every change to the routes the proxy is given from
	// its Ingresses and Gateways, with the same policy, before the routes
	// reach the proxy's pods. Only a SynapseProxy reads it. A routes change
	// then takes a few seconds longer to apply, and a pod that checks it
	// mounts the sticky signing key when the routes use sticky sessions.
	//
	// +optional
	Routes bool `json:"routes,omitempty"`
}

// ConfigCheckResult is what a finished check concluded.
//
// +kubebuilder:validation:Enum=Passed;Failed;NotRun
type ConfigCheckResult string

const (
	// ConfigCheckPassed means Synapse accepted the configuration.
	ConfigCheckPassed ConfigCheckResult = "Passed"
	// ConfigCheckFailed means Synapse refused the configuration.
	ConfigCheckFailed ConfigCheckResult = "Failed"
	// ConfigCheckNotRun means the check could not run and the policy let the
	// configuration through.
	ConfigCheckNotRun ConfigCheckResult = "NotRun"
)

// ConfigCheckStatus is the last finished check.
type ConfigCheckStatus struct {
	// Hash identifies what was checked: the image and the configuration. A
	// result holds only for it.
	Hash string `json:"hash"`

	// Result is what the check concluded.
	Result ConfigCheckResult `json:"result"`

	// Generation is the metadata.generation the verdict was reached at. A
	// refusal stands for the generation it was reached at: a later spec
	// change is checked again, because what the check reads outside the key
	// (a mounted Secret or ConfigMap) may have changed with it.
	//
	// +optional
	Generation int64 `json:"generation,omitempty"`
}

// RoutesCheckStatus is the last finished check of a routes file. Only the
// routes controller writes it.
type RoutesCheckStatus struct {
	// Hash identifies what was checked: the image and the routes. A result
	// holds only for it.
	Hash string `json:"hash"`

	// Result is what the check concluded. It is empty while the routes are
	// held without a verdict: Reason then says why.
	//
	// +optional
	Result ConfigCheckResult `json:"result,omitempty"`

	// Reason says why routes without a verdict are held. On a refusal it is
	// RoutesInUseRefused when the routes refused are the ones in use.
	//
	// +optional
	Reason string `json:"reason,omitempty"`

	// Message is what Synapse said when it refused the routes, or why they
	// are held.
	//
	// +optional
	Message string `json:"message,omitempty"`
}
