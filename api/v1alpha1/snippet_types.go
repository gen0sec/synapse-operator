package v1alpha1

// SnippetPhase names the Lua snippets that run in one phase. The operator
// copies the listed keys of the ConfigMap into the config Secret under names
// that carry a hash of the content, and lists the copies in the phase's
// `files`.
type SnippetPhase struct {
	// ConfigMapRef names the ConfigMap, in the namespace of the resource,
	// that holds the snippets.
	ConfigMapRef ObjectNameReference `json:"configMapRef"`

	// Keys lists the keys to load, in run order. A key the ConfigMap lacks is
	// an error. Synapse loads at most 16 files per phase, and the operator
	// takes at most 256 KiB of each.
	//
	// +listType=set
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=253
	Keys []string `json:"keys"`

	// InstructionLimit caps the VM instructions one call may run. Unset, no
	// instruction hook is installed and the deadline alone bounds a call.
	//
	// +optional
	// +kubebuilder:validation:Minimum=1
	InstructionLimit *int64 `json:"instructionLimit,omitempty"`

	// DeadlineMs is the wall-clock budget of one call, in milliseconds. Unset,
	// the phase takes spec.snippet.deadlineMs, else its own default.
	//
	// +optional
	// +kubebuilder:validation:Minimum=0
	DeadlineMs *int64 `json:"deadlineMs,omitempty"`

	// AllowBlock lets a snippet of this phase enforce a block verdict. Unset,
	// a block is recorded as a log entry and never enforced.
	//
	// +optional
	AllowBlock *bool `json:"allowBlock,omitempty"`

	// Filters names wirefilter expressions that a flow snippet asks for with
	// axon.filter(name). The flow phase only: Synapse refuses them under
	// accessByAxon.
	//
	// +optional
	// +kubebuilder:validation:MaxProperties=64
	Filters map[string]FilterExpression `json:"filters,omitempty"`
}

// FilterExpression is a wirefilter expression. Synapse rejects an empty one
// when it loads the snippets, and then runs without them.
//
// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=4096
type FilterExpression string

// SharedDict declares a dictionary that every snippet of every phase shares.
//
// +kubebuilder:validation:XValidation:rule="!self.name.startsWith('axon_')",message="name must not start with axon_, which Synapse reserves"
type SharedDict struct {
	// Name is how a snippet reaches the dictionary, as axon.shared.<name>.
	// Synapse reserves the prefix axon_.
	//
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9_-]+$`
	Name string `json:"name"`

	// Entries is the capacity of the dictionary, counted in entries and not
	// in bytes.
	//
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=10000000
	Entries int64 `json:"entries"`
}

// SnippetSettings are the settings of spec.snippet that apply to every phase.
// Each one that is set is written to its snippet.* key and refused in
// spec.config; each one left unset is not written, and Synapse's own default
// applies.
type SnippetSettings struct {
	// Required fails the start of Synapse when the snippets cannot load,
	// instead of running with them off. With it, a bad file stalls the roll
	// on the first node that gets it.
	//
	// +optional
	Required *bool `json:"required,omitempty"`

	// HotReload watches the snippet files and reloads them on save. For
	// development: the operator mounts a copy of the files, so it has nothing
	// to watch.
	//
	// +optional
	HotReload *bool `json:"hotReload,omitempty"`

	// ReloadDebounceMs is the debounce of the hot-reload watcher.
	//
	// +optional
	// +kubebuilder:validation:Minimum=0
	ReloadDebounceMs *int64 `json:"reloadDebounceMs,omitempty"`

	// MemoryLimitMB caps the Lua heap of one VM, in MiB. Each worker thread
	// has one VM per phase.
	//
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=4096
	MemoryLimitMB *int64 `json:"memoryLimitMB,omitempty"`

	// DeadlineMs is the wall-clock budget of one call, in milliseconds, for
	// each phase that sets no deadlineMs of its own.
	//
	// +optional
	// +kubebuilder:validation:Minimum=0
	DeadlineMs *int64 `json:"deadlineMs,omitempty"`

	// BreakerThreshold is the number of errors in a row after which a phase
	// disables itself until the next successful reload.
	//
	// +optional
	// +kubebuilder:validation:Minimum=0
	BreakerThreshold *int32 `json:"breakerThreshold,omitempty"`

	// SharedDicts declares the dictionaries the snippets share. A snippet
	// that names one that is not declared reads nil.
	//
	// +optional
	// +listType=map
	// +listMapKey=name
	SharedDicts []SharedDict `json:"sharedDicts,omitempty"`
}

// AgentSnippet configures the Lua snippets of an agent. An agent runs no
// proxy, so only the flow phase applies. With it set the operator writes
// snippet.enabled and snippet.flow_by_axon.files, and refuses those keys, and
// snippet.flow_by_axon.file and .block, in spec.config. The other keys under
// spec.config.snippet pass through.
type AgentSnippet struct {
	// FlowByAxon is the snippets that run on every flow event.
	FlowByAxon SnippetPhase `json:"flowByAxon"`

	SnippetSettings `json:",inline"`
}

// ProxySnippet configures the Lua snippets of a proxy. A proxy runs both
// phases. With it set the operator writes snippet.enabled and, for each phase
// that is set, snippet.<phase>.files, and refuses those keys, and the phase's
// file and block, in spec.config. The other keys under spec.config.snippet
// pass through. The typed settings own their keys the same way, while they
// are set. Synapse refuses `filters` under access_by_axon, and so does the
// CRD.
//
// +kubebuilder:validation:XValidation:rule="has(self.accessByAxon) || has(self.flowByAxon)",message="set accessByAxon, flowByAxon or both"
// +kubebuilder:validation:XValidation:rule="!has(self.accessByAxon) || !has(self.accessByAxon.filters)",message="filters are not supported under accessByAxon; Synapse refuses them there"
type ProxySnippet struct {
	// AccessByAxon is the snippets that run on every request, before it is
	// routed.
	//
	// +optional
	AccessByAxon *SnippetPhase `json:"accessByAxon,omitempty"`

	// FlowByAxon is the snippets that run on every flow event.
	//
	// +optional
	FlowByAxon *SnippetPhase `json:"flowByAxon,omitempty"`

	SnippetSettings `json:",inline"`
}
