package v1alpha1

// OTLPSpec is the OTLP exporter of the agent.
//
// +kubebuilder:validation:XValidation:rule="!has(self.headers) || has(self.endpoint)",message="headers needs endpoint"
// +kubebuilder:validation:XValidation:rule="!has(self.headers) || self.headers.all(h, self.headers.exists_one(o, o.name.lowerAscii() == h.name.lowerAscii()))",message="header names must be unique, whatever their case"
type OTLPSpec struct {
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
