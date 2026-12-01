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
}

// AgentSnippet configures the Lua snippets of an agent. An agent runs no
// proxy, so only the flow phase applies. With it set the operator writes
// snippet.enabled and snippet.flow_by_axon.files, and refuses those keys, and
// snippet.flow_by_axon.file and .block, in spec.config. The other keys under
// spec.config.snippet pass through.
type AgentSnippet struct {
	// FlowByAxon is the snippets that run on every flow event.
	FlowByAxon SnippetPhase `json:"flowByAxon"`
}

// ProxySnippet configures the Lua snippets of a proxy. A proxy runs both
// phases. With it set the operator writes snippet.enabled and, for each phase
// that is set, snippet.<phase>.files, and refuses those keys, and the phase's
// file and block, in spec.config. The other keys under spec.config.snippet
// pass through. Synapse refuses raw `filters` under access_by_axon.
//
// +kubebuilder:validation:XValidation:rule="has(self.accessByAxon) || has(self.flowByAxon)",message="set accessByAxon, flowByAxon or both"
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
}
