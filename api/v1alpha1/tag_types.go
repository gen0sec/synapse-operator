package v1alpha1

// TagSelectors are the rule tag selectors of an agent or a proxy.
type TagSelectors struct {
	// Tags limit the rules Synapse loads to those with a matching tag. Each
	// entry is an exact tag or a prefix ending in * (web-*). Empty means no
	// include filter. Tags are lowercase letters, digits, _ and -, up to 64
	// characters before the *. A change restarts the pods.
	//
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:Pattern=`^[a-z0-9_-]{1,64}\*?$`
	Tags []string `json:"tags,omitempty"`

	// ExcludeTags drop the rules with a matching tag. Same syntax as tags.
	//
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:Pattern=`^[a-z0-9_-]{1,64}\*?$`
	ExcludeTags []string `json:"excludeTags,omitempty"`
}
