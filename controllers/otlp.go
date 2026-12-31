package controllers

import (
	"context"
	"maps"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// resolveOTLPHeaders reads the header values that come from a Secret, by
// header name. A non-empty reason means a reference cannot be resolved and
// says why.
func resolveOTLPHeaders(ctx context.Context, c client.Reader, namespace string, otlp *synapsev1alpha1.OTLPSpec) (values map[string]string, reason, message string, err error) {
	if otlp == nil {
		return nil, "", "", nil
	}
	values = map[string]string{}
	for i, h := range otlp.Headers {
		if h.ValueFrom == nil {
			continue
		}
		value, reason, message, err := resolveSecretKey(ctx, c, namespace, &h.ValueFrom.SecretKeyRef,
			otlpHeaderPath(i).Child("valueFrom", "secretKeyRef").String())
		if err != nil || reason != "" {
			return nil, reason, message, err
		}
		values[h.Name] = value
	}
	return values, "", "", nil
}

func otlpHeaderPath(i int) *field.Path {
	return field.NewPath("spec", "telemetry", "otlp", "headers").Index(i)
}

// otlpHeaders is every header as it is rendered. secrets holds the values that
// come from a Secret; surrounding whitespace there is a file's line break, not
// part of the header. An error never repeats a value.
func otlpHeaders(otlp *synapsev1alpha1.OTLPSpec, secrets map[string]string) (map[string]string, field.ErrorList) {
	headers := map[string]string{}
	var errs field.ErrorList
	for i, h := range otlp.Headers {
		value, at := h.Value, otlpHeaderPath(i).Child("value")
		if h.ValueFrom != nil {
			value, at = strings.TrimSpace(secrets[h.Name]), otlpHeaderPath(i).Child("valueFrom", "secretKeyRef")
		}
		switch {
		case value == "":
			errs = append(errs, field.Invalid(at, "", "the header value is empty"))
		case !isHeaderValue(value):
			errs = append(errs, field.Invalid(at, "<redacted>", "the header value holds control characters or is not text"))
		}
		headers[h.Name] = value
	}
	return headers, errs
}

// isHeaderValue reports whether s can be sent as an HTTP header value.
func isHeaderValue(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsFunc(s, func(r rune) bool {
		return unicode.IsControl(r) && r != '\t'
	})
}

// otlpRedactions are the header values to drop from what Synapse says.
func otlpRedactions(otlp *synapsev1alpha1.OTLPSpec, secrets map[string]string) []string {
	if otlp == nil {
		return nil
	}
	headers, _ := otlpHeaders(otlp, secrets)
	return slices.Collect(maps.Values(headers))
}

// otlpHeaderSecretNames are the Secrets the headers read from.
func otlpHeaderSecretNames(otlp *synapsev1alpha1.OTLPSpec) []string {
	if otlp == nil {
		return nil
	}
	var names []string
	for _, h := range otlp.Headers {
		if h.ValueFrom != nil {
			names = append(names, h.ValueFrom.SecretKeyRef.Name)
		}
	}
	return names
}

// otlpConfig claims telemetry.otlp from the user's config and returns the
// headers to render. It does nothing while otlp is unset.
func otlpConfig(otlp *synapsev1alpha1.OTLPSpec, secrets map[string]string, raw map[string]any, specPath *field.Path) (map[string]string, field.ErrorList) {
	if otlp == nil {
		return nil, nil
	}
	errs := checkOwnedConfigKeysIn([]ownedConfigKey{
		{"telemetry.otlp", "use spec.telemetry.otlp instead, or unset it"},
	}, raw, specPath.Child("config"))
	headers, headerErrs := otlpHeaders(otlp, secrets)
	return headers, append(errs, headerErrs...)
}

// setOTLPConfig writes what otlp and its headers set.
func setOTLPConfig(cfg map[string]any, otlp *synapsev1alpha1.OTLPSpec, headers map[string]string) {
	if otlp != nil && otlp.Endpoint != "" {
		setConfig(cfg, "telemetry.otlp.endpoint", otlp.Endpoint)
	}
	if len(headers) > 0 {
		setConfig(cfg, "telemetry.otlp.headers", headers)
	}
}
