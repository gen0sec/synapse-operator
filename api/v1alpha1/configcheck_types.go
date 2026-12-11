package v1alpha1

// ConfigCheckPolicy says what a configuration check decides.
//
// +kubebuilder:validation:Enum=IfPossible;Required;Off
type ConfigCheckPolicy string

const (
	// ConfigCheckIfPossible holds back a configuration that Synapse refuses.
	// When the check cannot run, the configuration is applied.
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
