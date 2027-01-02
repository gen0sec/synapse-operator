package controllers

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"net/netip"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/yaml"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// Paths inside the proxy container. The rendered config points Synapse at
// them and the pod mounts them, so both sides take them from here.
const (
	proxyUpstreamsFile = "/etc/synapse/upstreams/upstreams.yaml"
	proxyCertsDir      = "/etc/synapse/certs"
)

// defaultInternalServicesPort is Synapse's own default for
// proxy.internal_services.port.
const defaultInternalServicesPort = 9180

// proxyConfigDefaults are the settings the operator applies unless
// spec.config says otherwise.
//
//go:embed proxyconfig_defaults.yaml
var proxyConfigDefaults []byte

// proxyConfigDefaultsJSON is the same document, converted once. A defaults
// file that does not parse stops the operator when it starts, not at the
// first reconcile.
var proxyConfigDefaultsJSON = func() []byte {
	out, err := yaml.YAMLToJSON(proxyConfigDefaults)
	if err != nil {
		panic(fmt.Sprintf("proxyconfig_defaults.yaml: %v", err))
	}
	if _, err := decodeConfigObject(out); err != nil {
		panic(fmt.Sprintf("proxyconfig_defaults.yaml: %v", err))
	}
	return out
}()

// ProxyConfigInput is everything a SynapseProxy's config.yaml is rendered
// from.
type ProxyConfigInput struct {
	Proxy *synapsev1alpha1.SynapseProxy
	// APIKey is the value spec.platform.apiKeySecretRef resolves to. It is
	// used only when that reference is set.
	APIKey string
	// AccessSnippetFiles and FlowSnippetFiles are the names of the snippet
	// files of spec.snippet, in run order, that the controller copied into
	// the config Secret. A phase that is set needs at least one.
	AccessSnippetFiles, FlowSnippetFiles []string
	// OTLPSecrets are the header values read from Secrets, by header name.
	OTLPSecrets map[string]string
	// CaptchaSecrets are the values of spec.captcha read from Secrets.
	CaptchaSecrets ProxyCaptchaSecrets
}

// ProxyConfigOutput is a rendered config.yaml. It can carry the platform API
// key, so it belongs in a Secret.
type ProxyConfigOutput struct {
	YAML []byte
	// Hash identifies YAML. It changes when, and only when, the pods need
	// the new file.
	Hash string
}

// ownedConfigKey is a Synapse config key spec.config may not set.
type ownedConfigKey struct {
	path string // dotted
	hint string // what to do instead
}

// ownedConfigKeys have exactly one writer each: a typed field of the spec, or
// the operator itself, which builds the pod around them. A key listed here is
// refused in spec.config rather than overridden, so the resource never says
// one thing while the proxy does another.
var ownedConfigKeys = []ownedConfigKey{
	{"mode", "the operator always runs a SynapseProxy in proxy mode"},
	{"daemon.enabled", "the operator runs Synapse in the foreground"},
	{"proxy.enabled", "the operator always runs a SynapseProxy as a proxy"},
	{"proxy.listeners", "use spec.listeners"},
	{"proxy.address_http", "use spec.listeners"},
	{"proxy.address_tls", "use spec.listeners"},
	{"proxy.certificates", "the operator mounts the certificates"},
	{"proxy.upstream.conf", "the operator mounts the routes"},
	// The whole section: a SynapseProxy takes its certificates from the
	// mounted Secret and never runs Synapse's built-in ACME client.
	{"proxy.acme", "a SynapseProxy does not use Synapse's built-in ACME client; issue certificates with cert-manager"},
	{"proxy.internal_services.enabled", "the health probes depend on the internal services"},
	{"proxy.tls_grade", "use spec.tls.grade"},
	{"proxy.trusted_proxies", "use spec.trustedProxies"},
	{"proxy.protocol", "use spec.proxyProtocol"},
	{"proxy.client_ip_header", "use spec.clientIPHeader"},
	{"proxy.tls_handshake_timeout_ms", "use spec.tlsHandshakeTimeoutMs"},
	{"proxy.server.threads", "use spec.server.threads"},
	{"proxy.server.work_stealing", "use spec.server.workStealing"},
	{"proxy.server.upstream_keepalive_pool_size", "use spec.server.upstreamKeepalivePoolSize"},
	{"proxy.server.listener_tasks_per_fd", "use spec.server.listenerTasksPerFD"},
	{"tags", "use spec.tags"},
	{"exclude_tags", "use spec.excludeTags"},
	{"logging.level", "use spec.logging.level"},
	{"logging.redact_query_params", "use spec.logging.redactQueryParams"},
	{"logging.access_log.sample_rate", "use spec.logging.accessLog.sampleRate"},
	{"logging.access_log.always_keep_errors", "use spec.logging.accessLog.alwaysKeepErrors"},
	{"platform.api_key", "use spec.platform.apiKeySecretRef"},
	// Aliases Synapse accepts for the two sections above. Beside the
	// operator's own `proxy` and `platform` they would be a duplicate key.
	{"pingora", "use the key proxy"},
	{"arxignis", "use the key platform"},
	// The older place for the IDS settings. Synapse ignores it whenever the
	// top-level `ids` section is there, and here it always is.
	{"firewall.ids", "use the top-level key ids"},
}

// RenderProxyConfig renders the config.yaml of a SynapseProxy.
//
// Three layers, lowest first: the operator's defaults, spec.config, then the
// typed fields and the keys the operator owns. It is a pure function of its
// input, and the output is byte-for-byte stable: map keys are sorted, and
// numbers and strings come out exactly as spec.config wrote them.
//
// Any error means no config: the caller leaves what is running alone.
func RenderProxyConfig(in ProxyConfigInput) (ProxyConfigOutput, field.ErrorList) {
	spec := &in.Proxy.Spec
	specPath := field.NewPath("spec")

	raw, err := decodeConfigObject(rawConfigBytes(spec))
	if err != nil {
		return ProxyConfigOutput{}, field.ErrorList{field.Invalid(specPath.Child("config"), "<config>", err.Error())}
	}

	errs := checkOwnedConfigKeys(raw, specPath.Child("config"))
	errs = append(errs, checkProxySnippetKeys(in, raw, specPath)...)
	otlp := proxyOTLPSpec(spec)
	headers, otlpErrs := otlpConfig(otlp, in.OTLPSecrets, raw, specPath)
	errs = append(errs, otlpErrs...)
	captcha, captchaErrs := captchaConfig(spec.Captcha, in.CaptchaSecrets, raw, specPath)
	errs = append(errs, captchaErrs...)
	for i, entry := range spec.TrustedProxies {
		if !isAddressOrPrefix(entry) {
			errs = append(errs, field.Invalid(specPath.Child("trustedProxies").Index(i), entry, "must be an IP address or a CIDR"))
		}
	}

	if name := spec.ClientIPHeader; name != "" {
		if msg := clientIPHeaderProblem(name); msg != "" {
			errs = append(errs, field.Invalid(specPath.Child("clientIPHeader"), name, msg))
		}
	}

	if ms := spec.TLSHandshakeTimeoutMs; ms != nil && (*ms < minTLSHandshakeTimeoutMs || *ms > maxTLSHandshakeTimeoutMs) {
		errs = append(errs, field.Invalid(specPath.Child("tlsHandshakeTimeoutMs"), *ms,
			fmt.Sprintf("must be between %d and %d (milliseconds)", minTLSHandshakeTimeoutMs, maxTLSHandshakeTimeoutMs)))
	}

	var sampleRate float64
	if lg := spec.Logging; lg != nil {
		if names := lg.RedactQueryParams; names != nil {
			for i, name := range *names {
				if strings.TrimSpace(name) == "" {
					errs = append(errs, field.Invalid(specPath.Child("logging", "redactQueryParams").Index(i), name,
						"must not be blank: Synapse drops a blank name, so it would only look like a mask"))
				}
			}
		}
		if al := lg.AccessLog; al != nil && al.SampleRate != "" {
			rate, msg := parseSampleRate(al.SampleRate)
			if msg != "" {
				errs = append(errs, field.Invalid(specPath.Child("logging", "accessLog", "sampleRate"), al.SampleRate, msg))
			}
			sampleRate = rate
		}
	}

	if pp := spec.ProxyProtocol; pp != nil && len(pp.TrustedSources) > 0 {
		at := specPath.Child("proxyProtocol", "trustedSources")
		if !pp.Enabled {
			errs = append(errs, field.Forbidden(at, "needs spec.proxyProtocol.enabled: true"))
		}
		for i, entry := range pp.TrustedSources {
			if !isAddressOrPrefix(entry) {
				errs = append(errs, field.Invalid(at.Index(i), entry, "must be an IP address or a CIDR"))
			}
		}
	}

	apiKey := ""
	if spec.Platform != nil && spec.Platform.APIKeySecretRef != nil {
		// A Secret made from a file ends in a newline, which is not part of
		// the key. Anything else that is not plain text cannot be one.
		apiKey = strings.TrimSpace(in.APIKey)
		ref := specPath.Child("platform", "apiKeySecretRef")
		switch {
		case apiKey == "":
			errs = append(errs, field.Invalid(ref, "", "the referenced Secret key is empty"))
		case !isPlainToken(apiKey):
			// The value is not repeated: it is, or was meant to be, a secret.
			errs = append(errs, field.Invalid(ref, "<redacted>", "the referenced Secret key holds whitespace or control characters, which an API key cannot"))
		}
	}

	cfg, err := decodeConfigObject(proxyConfigDefaultsJSON)
	if err != nil {
		return ProxyConfigOutput{}, field.ErrorList{field.InternalError(specPath, err)}
	}
	errs = append(errs, mergeConfig(cfg, raw, specPath.Child("config"))...)
	dropIDSEngineDefaults(cfg, raw)

	internalPort, portErr := internalServicesPort(cfg, specPath.Child("config"))
	if portErr != nil {
		errs = append(errs, portErr)
	}
	// The API server enforces the listener rules through the CRD. These two
	// are repeated because a CRD older than the operator would not, and
	// either mistake starts a proxy that listens on nothing.
	if len(spec.Listeners) == 0 {
		errs = append(errs, field.Required(specPath.Child("listeners"), "a proxy needs at least one listener"))
	}
	listeners := make([]any, 0, len(spec.Listeners))
	for i, l := range spec.Listeners {
		at := specPath.Child("listeners").Index(i)
		if l.Protocol != "HTTP" && l.Protocol != "TLS" {
			errs = append(errs, field.NotSupported(at.Child("protocol"), l.Protocol, []string{"HTTP", "TLS"}))
		}
		if portErr == nil && int64(l.Port) == internalPort {
			errs = append(errs, field.Invalid(at.Child("port"), l.Port,
				"is the port of Synapse's internal services (proxy.internal_services.port)"))
		}
		entry := map[string]any{
			"name":    l.Name,
			"address": fmt.Sprintf("0.0.0.0:%d", l.Port),
			"mode":    strings.ToLower(l.Protocol),
		}
		if l.TCPMSS != nil {
			entry["tcp_mss"] = int64(*l.TCPMSS)
		}
		listeners = append(listeners, entry)
	}
	if len(errs) > 0 {
		// A stable order: the errors are written to the resource's status,
		// which must not change from one render of the same spec to the next.
		sort.SliceStable(errs, func(i, j int) bool {
			if errs[i].Field != errs[j].Field {
				return errs[i].Field < errs[j].Field
			}
			return errs[i].Detail < errs[j].Detail
		})
		return ProxyConfigOutput{}, errs
	}

	setConfig(cfg, "mode", "proxy")
	setConfig(cfg, "daemon.enabled", false)
	setConfig(cfg, "proxy.listeners", listeners)
	setConfig(cfg, "proxy.certificates", proxyCertsDir)
	setConfig(cfg, "proxy.upstream.conf", proxyUpstreamsFile)
	setConfig(cfg, "proxy.internal_services.enabled", true)
	if spec.TLS != nil && spec.TLS.Grade != "" {
		setConfig(cfg, "proxy.tls_grade", spec.TLS.Grade)
	}
	if len(spec.TrustedProxies) > 0 {
		setConfig(cfg, "proxy.trusted_proxies", spec.TrustedProxies)
	}
	if spec.ClientIPHeader != "" {
		setConfig(cfg, "proxy.client_ip_header", spec.ClientIPHeader)
	}
	if ms := spec.TLSHandshakeTimeoutMs; ms != nil {
		setConfig(cfg, "proxy.tls_handshake_timeout_ms", int64(*ms))
	}
	if pp := spec.ProxyProtocol; pp != nil {
		setConfig(cfg, "proxy.protocol.enabled", pp.Enabled)
		if pp.Enabled && pp.TimeoutMs != nil {
			setConfig(cfg, "proxy.protocol.timeout_ms", int64(*pp.TimeoutMs))
		}
		if len(pp.TrustedSources) > 0 {
			setConfig(cfg, "proxy.protocol.trusted_sources", slices.Clone(pp.TrustedSources))
		}
	}
	if threads, ok := serverThreads(spec); ok {
		setConfig(cfg, "proxy.server.threads", threads)
	}
	if srv := spec.Server; srv != nil {
		if srv.WorkStealing != nil {
			setConfig(cfg, "proxy.server.work_stealing", *srv.WorkStealing)
		}
		if srv.UpstreamKeepalivePoolSize != nil {
			setConfig(cfg, "proxy.server.upstream_keepalive_pool_size", int64(*srv.UpstreamKeepalivePoolSize))
		}
		if srv.ListenerTasksPerFD != nil {
			setConfig(cfg, "proxy.server.listener_tasks_per_fd", int64(*srv.ListenerTasksPerFD))
		}
	}
	if len(spec.Tags) > 0 {
		setConfig(cfg, "tags", slices.Clone(spec.Tags))
	}
	if len(spec.ExcludeTags) > 0 {
		setConfig(cfg, "exclude_tags", slices.Clone(spec.ExcludeTags))
	}
	if sn := spec.Snippet; sn != nil {
		setConfig(cfg, "snippet.enabled", true)
		if sn.AccessByAxon != nil {
			setConfig(cfg, "snippet.access_by_axon.files", snippetPaths(in.AccessSnippetFiles))
		}
		if sn.FlowByAxon != nil {
			setConfig(cfg, "snippet.flow_by_axon.files", snippetPaths(in.FlowSnippetFiles))
		}
		setSnippetSettings(cfg, snippetSettings(sn.SnippetSettings, sn.AccessByAxon, sn.FlowByAxon))
	}
	if lg := spec.Logging; lg != nil {
		if lg.Level != "" {
			setConfig(cfg, "logging.level", lg.Level)
		}
		if names := lg.RedactQueryParams; names != nil {
			setConfig(cfg, "logging.redact_query_params", append([]string{}, *names...))
		}
		if al := lg.AccessLog; al != nil {
			if al.SampleRate != "" {
				setConfig(cfg, "logging.access_log.sample_rate", sampleRate)
			}
			if al.AlwaysKeepErrors != nil {
				setConfig(cfg, "logging.access_log.always_keep_errors", *al.AlwaysKeepErrors)
			}
		}
	}
	setOTLPConfig(cfg, otlp, headers)
	setCaptchaConfig(cfg, spec.Captcha, captcha)
	if apiKey != "" {
		setConfig(cfg, "platform.api_key", apiKey)
	}

	body, err := yaml.Marshal(cfg)
	if err != nil {
		return ProxyConfigOutput{}, field.ErrorList{field.InternalError(specPath, err)}
	}
	out := append([]byte("# Generated by synapse-operator from a SynapseProxy. Do not edit.\n"), body...)
	sum := sha256.Sum256(out)
	return ProxyConfigOutput{YAML: out, Hash: hex.EncodeToString(sum[:])}, nil
}

// maxServerThreads is the largest proxy.server.threads Synapse accepts.
const maxServerThreads = 1024

// serverThreads is the value of proxy.server.threads: spec.server.threads when
// set. Otherwise, a container that requests CPU and sets no CPU limit gets the
// request rounded up, since Synapse's "auto" would see every CPU of the node.
// With a limit, or no request, nothing is rendered and Synapse follows the
// cgroup quota.
func serverThreads(spec *synapsev1alpha1.SynapseProxySpec) (any, bool) {
	if srv := spec.Server; srv != nil && srv.Threads != nil {
		if srv.Threads.Type == intstr.String {
			return srv.Threads.StrVal, true
		}
		return int64(srv.Threads.IntVal), true
	}
	if _, limited := spec.Resources.Limits[corev1.ResourceCPU]; limited {
		return nil, false
	}
	request, ok := spec.Resources.Requests[corev1.ResourceCPU]
	if !ok || request.Sign() <= 0 {
		return nil, false
	}
	// Compare first: Value and MilliValue wrap on a request beyond int64.
	if request.Cmp(*resource.NewQuantity(maxServerThreads, resource.DecimalSI)) >= 0 {
		return int64(maxServerThreads), true
	}
	return max(request.Value(), 1), true
}

func rawConfigBytes(spec *synapsev1alpha1.SynapseProxySpec) []byte {
	if spec.Config == nil {
		return nil
	}
	return spec.Config.Raw
}

// decodeConfigObject decodes one JSON object, keeping numbers as written: a
// float64 would silently round a 64-bit byte limit.
func decodeConfigObject(data []byte) (map[string]any, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return map[string]any{}, nil
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var value any
	if err := dec.Decode(&value); err != nil {
		return nil, fmt.Errorf("is not valid JSON: %w", err)
	}
	obj, ok := value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("must be an object")
	}
	return obj, nil
}

// checkProxySnippetKeys is the conditional ownership of spec.snippet: only
// while it is set, and only for the phases it sets. The rest of
// spec.config.snippet, such as required and the other phase, is the user's.
func checkProxySnippetKeys(in ProxyConfigInput, raw map[string]any, specPath *field.Path) field.ErrorList {
	sn := in.Proxy.Spec.Snippet
	if sn == nil {
		return nil
	}
	const hint = "use spec.snippet, or remove it"
	keys := []ownedConfigKey{{"snippet.enabled", hint}}
	var errs field.ErrorList
	for _, phase := range []struct {
		set   bool
		name  string
		raw   string
		files []string
	}{
		{sn.AccessByAxon != nil, "accessByAxon", "access_by_axon", in.AccessSnippetFiles},
		{sn.FlowByAxon != nil, "flowByAxon", "flow_by_axon", in.FlowSnippetFiles},
	} {
		if !phase.set {
			continue
		}
		for _, k := range []string{"file", "files", "block"} {
			keys = append(keys, ownedConfigKey{"snippet." + phase.raw + "." + k, hint})
		}
		if len(phase.files) == 0 {
			errs = append(errs, field.Invalid(specPath.Child("snippet", phase.name), "<keys>", "no snippet files were resolved"))
		}
	}
	keys = append(keys, snippetSettingKeys(snippetSettings(sn.SnippetSettings, sn.AccessByAxon, sn.FlowByAxon),
		"use spec.snippet, or remove the key")...)
	return append(checkOwnedConfigKeysIn(keys, raw, specPath.Child("config")), errs...)
}

func snippetPaths(names []string) []string {
	paths := make([]string, len(names))
	for i, name := range names {
		paths[i] = proxyConfigDir + "/" + name
	}
	return paths
}

// checkOwnedConfigKeys reports every owned key raw sets, and every place raw
// puts something other than an object where an owned key has to live.
func checkOwnedConfigKeys(raw map[string]any, base *field.Path) field.ErrorList {
	return checkOwnedConfigKeysIn(ownedConfigKeys, raw, base)
}

// checkOwnedConfigKeysIn is checkOwnedConfigKeys for a given list of keys.
func checkOwnedConfigKeysIn(keys []ownedConfigKey, raw map[string]any, base *field.Path) field.ErrorList {
	var errs field.ErrorList
	notObjects := map[string]bool{}
	for _, owned := range keys {
		parts := strings.Split(owned.path, ".")
		cur, path := raw, base
		for i, part := range parts {
			path = path.Child(part)
			value, present := cur[part]
			if !present {
				break
			}
			if i == len(parts)-1 {
				errs = append(errs, field.Forbidden(path, owned.hint))
				break
			}
			if value == nil {
				break
			}
			next, isObject := value.(map[string]any)
			if !isObject {
				if !notObjects[path.String()] {
					notObjects[path.String()] = true
					errs = append(errs, field.Invalid(path, "<config>", "must be an object"))
				}
				break
			}
			cur = next
		}
	}
	return errs
}

// dropIDSEngineDefaults takes back the defaults that start the IDS when the
// node's agent inspects the decrypted traffic (ids.post_tls.mode offload).
//
// The defaults turn the IDS on for the inspection a proxy runs inline. Under
// offload the proxy runs none, yet ids.enabled still starts Synapse's packet
// IDS on the pod's interface, through AF_PACKET when XDP is unavailable. That
// repeats the agent's work. Mode off is left alone: no agent takes over there.
//
// raw is spec.config. One that sets ids.enabled, or gives an interface an IDS
// feature, which Synapse refuses with the IDS off, keeps the defaults.
func dropIDSEngineDefaults(cfg, raw map[string]any) {
	ids, _ := cfg["ids"].(map[string]any)
	postTLS, _ := ids["post_tls"].(map[string]any)
	if postTLS["mode"] != "offload" {
		return
	}
	set, _ := raw["ids"].(map[string]any)
	if _, ok := set["enabled"]; ok || interfaceRunsIDS(raw) {
		return
	}
	ids["enabled"] = false
	if _, ok := set["rule_paths"]; !ok {
		delete(ids, "rule_paths")
	}
}

// interfaceRunsIDS reports whether an entry of network.interfaces lists an IDS
// feature.
func interfaceRunsIDS(raw map[string]any) bool {
	network, _ := raw["network"].(map[string]any)
	interfaces, _ := network["interfaces"].(map[string]any)
	for _, entry := range interfaces {
		spec, _ := entry.(map[string]any)
		features, _ := spec["features"].([]any)
		if slices.Contains(features, any("ids")) || slices.Contains(features, any("ids_egress")) {
			return true
		}
	}
	return false
}

// mergeConfig overlays src, which is spec.config, on dst. Objects merge key
// by key and anything else replaces, as in a JSON merge patch, with two
// refusals.
//
// A null removes the key: Synapse has no use for a null, and for most keys it
// is a type error that stops the proxy from starting. But a null on an object
// of defaults would remove every default under it, and that is what a section
// whose keys are all commented out looks like, so it is refused instead.
func mergeConfig(dst, src map[string]any, at *field.Path) field.ErrorList {
	var errs field.ErrorList
	for key, value := range src {
		here := at.Child(key)
		if !isConfigText(key) {
			errs = append(errs, field.Invalid(at, "<key>", "a key holds control characters"))
			continue
		}
		switch v := value.(type) {
		case nil:
			if _, isObject := dst[key].(map[string]any); isObject {
				errs = append(errs, field.Invalid(here, "null",
					"would remove every default under this key; delete the key, or set the values to change"))
				continue
			}
			delete(dst, key)
		case map[string]any:
			into, isObject := dst[key].(map[string]any)
			if !isObject {
				into = map[string]any{}
				dst[key] = into
			}
			errs = append(errs, mergeConfig(into, v, here)...)
		default:
			clean, valueErrs := cleanConfigValue(value, here)
			errs = append(errs, valueErrs...)
			dst[key] = clean
		}
	}
	return errs
}

// cleanConfigValue checks a value that is copied as it is: a scalar or a
// list. Text must be something YAML can carry. A null inside a list is
// refused, since an element cannot be "removed"; inside an object in a list
// it is dropped like any other.
func cleanConfigValue(value any, at *field.Path) (any, field.ErrorList) {
	switch v := value.(type) {
	case string:
		if !isConfigText(v) {
			return v, field.ErrorList{field.Invalid(at, "<text>", "holds control characters")}
		}
	case []any:
		var errs field.ErrorList
		out := make([]any, 0, len(v))
		for i, element := range v {
			if element == nil {
				errs = append(errs, field.Invalid(at.Index(i), "null", "a list cannot hold a null"))
				continue
			}
			clean, elementErrs := cleanConfigValue(element, at.Index(i))
			errs = append(errs, elementErrs...)
			out = append(out, clean)
		}
		return out, errs
	case map[string]any:
		out := map[string]any{}
		return out, mergeConfig(out, v, at)
	}
	return value, nil
}

// isConfigText reports whether s is text YAML can carry: no control
// characters but tab and the line breaks.
func isConfigText(s string) bool {
	return !strings.ContainsFunc(s, func(r rune) bool {
		return unicode.IsControl(r) && r != '\t' && r != '\n' && r != '\r'
	})
}

// isPlainToken reports whether s could be an API key: text with no
// whitespace or control characters in it.
func isPlainToken(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsFunc(s, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	})
}

// setConfig sets a dotted key, creating the objects on the way. The owned-key
// check has already refused anything else in their place.
func setConfig(cfg map[string]any, path string, value any) {
	parts := strings.Split(path, ".")
	for _, part := range parts[:len(parts)-1] {
		next, isObject := cfg[part].(map[string]any)
		if !isObject {
			next = map[string]any{}
			cfg[part] = next
		}
		cfg = next
	}
	cfg[parts[len(parts)-1]] = value
}

// setConfigDefault sets path when the key is absent or null. An empty string
// means unset: the key is removed and not defaulted, so the setting is left
// out of the rendered config.
func setConfigDefault(cfg map[string]any, path string, value any) {
	parts := strings.Split(path, ".")
	cur := cfg
	for _, part := range parts[:len(parts)-1] {
		next, isObject := cur[part].(map[string]any)
		if !isObject {
			next = map[string]any{}
			cur[part] = next
		}
		cur = next
	}
	last := parts[len(parts)-1]
	switch cur[last] {
	case nil:
		cur[last] = value
	case "":
		delete(cur, last)
	}
}

// internalServicesPort is the port the merged config gives Synapse's internal
// services, or Synapse's default. A value that is there but is not a port is
// an error: read loosely it would pass for the default, and the listeners
// would be checked against the wrong port.
func internalServicesPort(cfg map[string]any, config *field.Path) (int64, *field.Error) {
	proxy, _ := cfg["proxy"].(map[string]any)
	services, _ := proxy["internal_services"].(map[string]any)
	value, set := services["port"]
	if !set {
		return defaultInternalServicesPort, nil
	}
	if n, isNumber := value.(json.Number); isNumber {
		if port, err := strconv.ParseInt(n.String(), 10, 64); err == nil && port >= 1 && port <= 65535 {
			return port, nil
		}
	}
	return 0, field.Invalid(config.Child("proxy", "internal_services", "port"), fmt.Sprint(value), "must be a port number, 1 to 65535")
}

func isAddressOrPrefix(s string) bool {
	if _, err := netip.ParsePrefix(s); err == nil {
		return true
	}
	// Synapse does not parse an address with a zone, such as fe80::1%eth0.
	addr, err := netip.ParseAddr(s)
	return err == nil && addr.Zone() == ""
}

// clientIPHeaderProblem says why Synapse refuses name as proxy.client_ip_header,
// or returns "" when it accepts it. Synapse takes any HTTP header name (an
// RFC 7230 token, whatever its case) except X-Forwarded-For.
func clientIPHeaderProblem(name string) string {
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= '0' && c <= '9', c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z':
		case strings.IndexByte("!#$%&'*+-.^_`|~", c) >= 0:
		default:
			return "must be a valid HTTP header name"
		}
	}
	if strings.EqualFold(name, "X-Forwarded-For") {
		return "X-Forwarded-For is walked as a chain and is not a single-IP header"
	}
	return ""
}

const (
	minTLSHandshakeTimeoutMs = 100
	maxTLSHandshakeTimeoutMs = 60000
)

// sampleRatePattern is a plain decimal: no sign, exponent, hex, separator,
// NaN or Inf.
var sampleRatePattern = regexp.MustCompile(`^([0-9]+(\.[0-9]+)?|\.[0-9]+)$`)

// parseSampleRate reads logging.access_log.sample_rate, which Synapse takes
// in 0.0 to 1.0. It returns why s is refused, or "".
func parseSampleRate(s string) (float64, string) {
	if !sampleRatePattern.MatchString(s) {
		return 0, "must be a decimal number from 0 to 1, such as 0.1"
	}
	rate, err := strconv.ParseFloat(s, 64)
	if err != nil || rate < 0 || rate > 1 {
		return 0, "must be between 0 and 1"
	}
	return rate, ""
}

func proxyOTLPSpec(spec *synapsev1alpha1.SynapseProxySpec) *synapsev1alpha1.OTLPSpec {
	if spec.Telemetry == nil {
		return nil
	}
	return spec.Telemetry.OTLP
}

// proxyConfigRedactions returns the secret values of a rendered config.yaml:
// the API key, the OTLP header values and the captcha keys. Reading them from the config that a
// check mounts still works once the user's Secret is deleted or rotated.
func proxyConfigRedactions(configYAML []byte) []string {
	// Much of this is whatever spec.config says. Decoding into typed fields
	// would lose every value over one node of another type.
	var cfg map[string]any
	if err := yaml.Unmarshal(configYAML, &cfg); err != nil {
		return nil
	}
	var values []string
	if key, ok := nestedMap(cfg, "platform")["api_key"].(string); ok && key != "" {
		values = append(values, key)
	}
	headers := nestedMap(cfg, "telemetry", "otlp", "headers")
	for _, name := range slices.Sorted(maps.Keys(headers)) {
		if v, ok := headers[name].(string); ok && v != "" {
			values = append(values, v)
		}
	}
	captcha := nestedMap(cfg, "proxy", "captcha")
	for _, key := range []string{"jwt_secret", "secret_key", "site_key"} {
		if v, ok := captcha[key].(string); ok && v != "" {
			values = append(values, v)
		}
	}
	return values
}
