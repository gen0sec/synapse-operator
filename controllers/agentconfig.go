package controllers

import (
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/yaml"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// agentConfigDefaults are the settings the operator applies to a SynapseAgent
// unless spec.config says otherwise.
//
//go:embed agentconfig_defaults.yaml
var agentConfigDefaults []byte

// agentConfigDefaultsJSON is the same document, converted once. A defaults
// file that does not parse stops the operator when it starts, not at the
// first reconcile.
var agentConfigDefaultsJSON = func() []byte {
	out, err := yaml.YAMLToJSON(agentConfigDefaults)
	if err != nil {
		panic(fmt.Sprintf("agentconfig_defaults.yaml: %v", err))
	}
	if _, err := decodeConfigObject(out); err != nil {
		panic(fmt.Sprintf("agentconfig_defaults.yaml: %v", err))
	}
	return out
}()

// AgentConfigInput is everything a SynapseAgent's config.yaml is rendered
// from.
type AgentConfigInput struct {
	Agent *synapsev1alpha1.SynapseAgent
	// APIKey is the value spec.platform.apiKeySecretRef resolves to. It is
	// used only when that reference is set.
	APIKey string
	// HomeNet is the HOME_NET the operator computed from the cluster, in
	// Synapse's "[a,b]" form. spec.ids.homeNet wins over it. It comes from the
	// operator, not from a user, so it is not validated here.
	HomeNet string
	// ClusterID is the operator's own cluster id. It is rendered as
	// platform.identity.cluster for an agent with identity typed-enabled and
	// no spec.platform.identity.cluster of its own.
	ClusterID string
	// RuleFiles are the names of the rule files the controller copied into
	// the config Secret, in the order they load.
	RuleFiles []string
	// SnippetFiles are the names of the snippet files of spec.snippet, in
	// run order. They are required when spec.snippet is set.
	SnippetFiles []string
	// OTLPSecrets are the values of the headers of spec.telemetry.otlp that
	// come from a Secret, by header name.
	OTLPSecrets map[string]string
}

// AgentConfigOutput is a rendered config.yaml. It can carry the platform API
// key, so it belongs in a Secret.
type AgentConfigOutput struct {
	YAML []byte
	// Hash identifies YAML.
	Hash string
	// RestartHash identifies YAML without the settings Synapse reloads from a
	// changed file. A change to those alone leaves it as it was, so it is
	// what the pod template carries.
	RestartHash string
}

// agentOwnedConfigKeys have exactly one writer each: a typed field of the
// spec, or the operator itself, which builds the pod around them. A key
// listed here is refused in spec.config rather than overridden.
var agentOwnedConfigKeys = []ownedConfigKey{
	{"mode", "the operator always runs a SynapseAgent in agent mode"},
	{"daemon.enabled", "the operator runs Synapse in the foreground"},
	{"proxy", "a SynapseAgent runs no proxy; use a SynapseProxy"},
	// Aliases Synapse accepts for the sections above and below. Beside the
	// operator's own `platform` they would be a duplicate key.
	{"pingora", "a SynapseAgent runs no proxy; use a SynapseProxy"},
	{"arxignis", "use the key platform"},
	// The older place for the IDS settings. Synapse ignores it whenever the
	// top-level `ids` section is there, and here it always is.
	{"firewall.ids", "use the top-level key ids"},
	{"logging.level", "use spec.logging.level"},
	{"logging.eve_log", "use spec.logging.eve"},
	{"platform.api_key", "use spec.platform.apiKeySecretRef"},
	{"platform.identity.enabled", "use spec.platform.identity.enabled"},
	{"platform.identity.cluster", "use spec.platform.identity.cluster"},
	{"network.ifaces", "use spec.capture.interfaces"},
	{"ids.enabled", "use spec.ids.enabled"},
	{"ids.enforce_block", "use spec.ids.enforceBlock"},
	{"ids.address_vars.HOME_NET", "use spec.ids.homeNet"},
	{"tags", "use spec.tags"},
	{"exclude_tags", "use spec.excludeTags"},
}

// agentPlatformAPIURL is the base url of the identity and policy-edges feeds.
// Synapse appends the feed's own path to it.
const agentPlatformAPIURL = "https://api.gen0sec.com/v1"

// agentIdentityEnabled is true when spec.platform.identity.enabled is set to
// true. A raw platform.identity block does not count.
func agentIdentityEnabled(spec *synapsev1alpha1.SynapseAgentSpec) bool {
	p := spec.Platform
	return p != nil && p.Identity != nil && p.Identity.Enabled != nil && *p.Identity.Enabled
}

// agentEveDir is where a file EVE log lives in the pod.
const agentEveDir = "/var/log/synapse-eve"

// agentBaselineDir is where the edge baseline volume is mounted in the pod.
const agentBaselineDir = "/var/lib/synapse-baseline"

// agentBaselineVolume is the name of the edge baseline volume.
const agentBaselineVolume = "edge-baseline"

// agentBaseline is spec.eastWest.baseline, or nil when it is unset.
func agentBaseline(spec *synapsev1alpha1.SynapseAgentSpec) *synapsev1alpha1.EdgeBaselineSpec {
	if spec.EastWest == nil {
		return nil
	}
	return spec.EastWest.Baseline
}

// agentDetectionsEnabled is spec.eastWest.detections.enabled, or nil when it
// is unset.
func agentDetectionsEnabled(spec *synapsev1alpha1.SynapseAgentSpec) *bool {
	if spec.EastWest == nil || spec.EastWest.Detections == nil {
		return nil
	}
	return spec.EastWest.Detections.Enabled
}

// agentBaselineOn is true when spec.eastWest.baseline.enabled is true.
func agentBaselineOn(spec *synapsev1alpha1.SynapseAgentSpec) bool {
	b := agentBaseline(spec)
	return b != nil && b.Enabled
}

// eveLogFile is the value of logging.eve_log.file: Synapse's own names for
// the two streams, or the file in the pod.
func eveLogFile(eve *synapsev1alpha1.EveLogSpec) string {
	switch eve.Output {
	case "stderr":
		return "stderr"
	case "file":
		return agentEveDir + "/eve.json"
	}
	return "stdout"
}

// RenderAgentConfig renders the config.yaml of a SynapseAgent.
//
// Three layers, lowest first: the operator's defaults, spec.config, then the
// typed fields and the values the controller passes in. It is a pure
// function of its input, and the output is byte-for-byte stable.
//
// Any error means no config: the caller leaves what is running alone.
func RenderAgentConfig(in AgentConfigInput) (AgentConfigOutput, error) {
	spec := &in.Agent.Spec
	specPath := field.NewPath("spec")

	var rawJSON []byte
	if spec.Config != nil {
		rawJSON = spec.Config.Raw
	}
	raw, err := decodeConfigObject(rawJSON)
	if err != nil {
		return AgentConfigOutput{}, field.ErrorList{field.Invalid(specPath.Child("config"), "<config>", err.Error())}.ToAggregate()
	}

	errs := checkOwnedConfigKeysIn(agentOwnedConfigKeys, raw, specPath.Child("config"))

	// Unlike the owned keys, this one is refused only while the typed field is
	// set: a raw policy_edges block alone is passed through.
	if spec.Platform != nil && spec.Platform.PolicyEdges != nil && spec.Platform.PolicyEdges.Enabled != nil {
		errs = append(errs, checkOwnedConfigKeysIn([]ownedConfigKey{
			{"platform.policy_edges.enabled", "use spec.platform.policyEdges.enabled, or remove it from spec.platform"},
		}, raw, specPath.Child("config"))...)
	}

	// Like policy_edges, owned only while the typed field is set: with
	// spec.snippet unset a raw snippet block is passed through.
	if spec.Snippet != nil {
		const hint = "use spec.snippet.flowByAxon, or remove spec.snippet"
		errs = append(errs, checkOwnedConfigKeysIn([]ownedConfigKey{
			{"snippet.enabled", hint},
			{"snippet.flow_by_axon.file", hint},
			{"snippet.flow_by_axon.files", hint},
			{"snippet.flow_by_axon.block", hint},
		}, raw, specPath.Child("config"))...)
		errs = append(errs, checkOwnedConfigKeysIn(snippetSettingKeys(
			snippetSettings(spec.Snippet.SnippetSettings, nil, &spec.Snippet.FlowByAxon), "use spec.snippet, or remove the key"),
			raw, specPath.Child("config"))...)
		if len(in.SnippetFiles) == 0 {
			errs = append(errs, field.Invalid(specPath.Child("snippet", "flowByAxon"), "<keys>", "no snippet files were resolved"))
		}
	}

	// Owned only while the struct is set: with spec.eastWest.baseline unset a
	// raw east_west.baseline block is passed through.
	if agentBaseline(spec) != nil {
		const hint = "use spec.eastWest.baseline instead, or unset it"
		errs = append(errs, checkOwnedConfigKeysIn([]ownedConfigKey{
			{"east_west.baseline.enabled", hint},
			{"east_west.baseline.path", hint},
			{"east_west.baseline.learning_secs", hint},
			{"east_west.baseline.new_edge_ttl_secs", hint},
		}, raw, specPath.Child("config"))...)
		if agentBaseline(spec).UDP != nil {
			errs = append(errs, checkOwnedConfigKeysIn([]ownedConfigKey{
				{"east_west.baseline.udp.enabled", "use spec.eastWest.baseline.udp instead, or unset it"},
			}, raw, specPath.Child("config"))...)
		}
	}

	// Owned only while the field is set, like the baseline above.
	if agentDetectionsEnabled(spec) != nil {
		errs = append(errs, checkOwnedConfigKeysIn([]ownedConfigKey{
			{"east_west.detections.enabled", "use spec.eastWest.detections.enabled instead, or unset it"},
		}, raw, specPath.Child("config"))...)
	}

	// Owned only while the field is set, like the baseline above.
	var headers map[string]string
	otlp := agentOTLP(spec)
	if otlp != nil {
		errs = append(errs, checkOwnedConfigKeysIn([]ownedConfigKey{
			{"telemetry.otlp", "use spec.telemetry.otlp instead, or unset it"},
		}, raw, specPath.Child("config"))...)
		var headerErrs field.ErrorList
		headers, headerErrs = otlpHeaders(otlp, in.OTLPSecrets)
		errs = append(errs, headerErrs...)
	}

	observer := agentObserverSettings(spec.Capture)
	errs = append(errs, checkObserverConflicts(observer, spec.Capture, raw, specPath)...)

	apiKey := ""
	if spec.Platform != nil && spec.Platform.APIKeySecretRef != nil {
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

	homeNet := in.HomeNet
	if spec.IDS != nil && len(spec.IDS.HomeNet) > 0 {
		// HOME_NET is hot-swapped into running agents, so an entry that is
		// not an address or a CIDR (a comma, a bracket, "any") must not
		// reach the file. A bare address is written as it is.
		for i, entry := range spec.IDS.HomeNet {
			if !isAddressOrPrefix(entry) {
				errs = append(errs, field.Invalid(specPath.Child("ids", "homeNet").Index(i), entry, "must be an IP address or a CIDR"))
			}
		}
		homeNet = "[" + strings.Join(spec.IDS.HomeNet, ",") + "]"
	}
	if spec.Platform != nil && spec.Platform.Identity != nil && !isConfigText(spec.Platform.Identity.Cluster) {
		errs = append(errs, field.Invalid(specPath.Child("platform", "identity", "cluster"), "<text>", "holds control characters"))
	}
	if c := spec.Capture; c != nil {
		for i, name := range c.ObserveInterfaces {
			if !isConfigText(name) {
				errs = append(errs, field.Invalid(specPath.Child("capture", "observeInterfaces").Index(i), "<text>", "holds control characters"))
			}
		}
		for i, name := range c.ObserveEgressInterfaces {
			if !isConfigText(name) {
				errs = append(errs, field.Invalid(specPath.Child("capture", "observeEgressInterfaces").Index(i), "<text>", "holds control characters"))
			}
		}
	}
	if spec.Capture != nil {
		if network, ok := raw["network"].(map[string]any); ok && len(spec.Capture.Interfaces) > 0 && network["iface"] != nil {
			errs = append(errs, field.Forbidden(specPath.Child("config", "network", "iface"),
				"spec.capture.interfaces is set, and Synapse ignores network.iface beside network.ifaces; use spec.capture.interfaces, or remove network.iface"))
		}
		for i, name := range spec.Capture.Interfaces {
			if !isConfigText(name) {
				errs = append(errs, field.Invalid(specPath.Child("capture", "interfaces").Index(i), "<text>", "holds control characters"))
			}
		}
	}

	cfg, err := decodeConfigObject(agentConfigDefaultsJSON)
	if err != nil {
		return AgentConfigOutput{}, field.ErrorList{field.InternalError(specPath, err)}.ToAggregate()
	}
	errs = append(errs, mergeConfig(cfg, raw, specPath.Child("config"))...)
	if len(errs) > 0 {
		// A stable order: the errors are written to the resource's status,
		// which must not change from one render of the same spec to the next.
		sort.SliceStable(errs, func(i, j int) bool {
			if errs[i].Field != errs[j].Field {
				return errs[i].Field < errs[j].Field
			}
			return errs[i].Detail < errs[j].Detail
		})
		return AgentConfigOutput{}, errs.ToAggregate()
	}

	setConfig(cfg, "mode", "agent")
	setConfig(cfg, "daemon.enabled", false)
	if spec.Logging != nil && spec.Logging.Level != "" {
		setConfig(cfg, "logging.level", spec.Logging.Level)
	}
	if spec.Logging != nil && spec.Logging.Eve != nil && spec.Logging.Eve.Enabled {
		eve := spec.Logging.Eve
		setConfig(cfg, "logging.eve_log.enabled", true)
		setConfig(cfg, "logging.eve_log.file", eveLogFile(eve))
		if len(eve.EventTypes) > 0 {
			types := slices.Clone(eve.EventTypes)
			sort.Strings(types)
			setConfig(cfg, "logging.eve_log.event_types", types)
		}
	}
	if apiKey != "" {
		setConfig(cfg, "platform.api_key", apiKey)
	}
	if otlp != nil && otlp.Endpoint != "" {
		setConfig(cfg, "telemetry.otlp.endpoint", otlp.Endpoint)
	}
	if len(headers) > 0 {
		setConfig(cfg, "telemetry.otlp.headers", headers)
	}
	if id := spec.Platform; id != nil && id.Identity != nil {
		if id.Identity.Enabled != nil {
			setConfig(cfg, "platform.identity.enabled", *id.Identity.Enabled)
		}
		switch {
		case id.Identity.Cluster != "":
			setConfig(cfg, "platform.identity.cluster", id.Identity.Cluster)
		case agentIdentityEnabled(spec) && in.ClusterID != "":
			setConfig(cfg, "platform.identity.cluster", in.ClusterID)
		}
	}
	// Rendered only for an explicit typed value, false included: the agent
	// enables a policy_edges block by default, so a raw block beside a typed
	// false would otherwise turn the feed on.
	if p := spec.Platform; p != nil && p.PolicyEdges != nil && p.PolicyEdges.Enabled != nil {
		setConfig(cfg, "platform.policy_edges.enabled", *p.PolicyEdges.Enabled)
	}
	if len(spec.Tags) > 0 {
		setConfig(cfg, "tags", slices.Clone(spec.Tags))
	}
	if len(spec.ExcludeTags) > 0 {
		setConfig(cfg, "exclude_tags", slices.Clone(spec.ExcludeTags))
	}
	if spec.Snippet != nil {
		paths := make([]string, len(in.SnippetFiles))
		for i, name := range in.SnippetFiles {
			paths[i] = agentConfigDir + "/" + name
		}
		setConfig(cfg, "snippet.enabled", true)
		setConfig(cfg, "snippet.flow_by_axon.files", paths)
		setSnippetSettings(cfg, snippetSettings(spec.Snippet.SnippetSettings, nil, &spec.Snippet.FlowByAxon))
	}
	// With the struct set, enabled is always written: the agent's own
	// default must not decide, and a raw block cannot turn it on.
	if b := agentBaseline(spec); b != nil {
		setConfig(cfg, "east_west.baseline.enabled", b.Enabled)
		if b.Enabled {
			setConfig(cfg, "east_west.baseline.path", agentBaselineDir+"/edge-baseline.bin")
			if b.LearningSeconds != nil {
				setConfig(cfg, "east_west.baseline.learning_secs", *b.LearningSeconds)
			}
			if b.NewEdgeTTLSeconds != nil {
				setConfig(cfg, "east_west.baseline.new_edge_ttl_secs", *b.NewEdgeTTLSeconds)
			}
			if b.UDP != nil {
				setConfig(cfg, "east_west.baseline.udp.enabled", b.UDP.Enabled)
			}
		}
	}
	if d := agentDetectionsEnabled(spec); d != nil {
		setConfig(cfg, "east_west.detections.enabled", *d)
	}
	// Defaults come last, so they see the merged raw config and every typed
	// field. Only a feed the typed fields turn on gets any.
	if agentIdentityEnabled(spec) {
		setConfigDefault(cfg, "platform.identity.url", agentPlatformAPIURL)
		setConfigDefault(cfg, "platform.identity.path", agentDataDir+"/identity.mmdb")
	}
	if p := spec.Platform; p != nil && p.PolicyEdges != nil && p.PolicyEdges.Enabled != nil && *p.PolicyEdges.Enabled {
		setConfigDefault(cfg, "platform.policy_edges.url", agentPlatformAPIURL)
		setConfigDefault(cfg, "platform.policy_edges.path", agentDataDir+"/policy-edges.txt")
	}
	if c := spec.Capture; c != nil {
		if len(c.Interfaces) > 0 {
			setConfig(cfg, "network.ifaces", c.Interfaces)
			// Synapse reads ifaces first and ignores iface when both are
			// set. Dropping iface leaves one place that names the interfaces.
			if network, ok := cfg["network"].(map[string]any); ok {
				delete(network, "iface")
			}
		}
	}
	for _, key := range observerConfigKeys {
		if v, ok := observer[key]; ok {
			setConfig(cfg, "capture."+key, v)
		}
	}
	if ids := spec.IDS; ids != nil {
		if ids.Enabled != nil {
			setConfig(cfg, "ids.enabled", *ids.Enabled)
		}
		if ids.EnforceBlock != nil {
			setConfig(cfg, "ids.enforce_block", *ids.EnforceBlock)
		}
	}
	if homeNet != "" {
		setConfig(cfg, "ids.address_vars.HOME_NET", homeNet)
	}
	if len(in.RuleFiles) > 0 {
		ids, _ := cfg["ids"].(map[string]any)
		paths, isList := ids["rule_paths"].([]any)
		if _, set := ids["rule_paths"]; set && !isList {
			return AgentConfigOutput{}, field.ErrorList{field.Invalid(specPath.Child("config", "ids", "rule_paths"), "<value>",
				"must be a list when spec.ids.rules is set")}.ToAggregate()
		}
		for _, name := range in.RuleFiles {
			paths = append(paths, agentConfigDir+"/"+name)
		}
		setConfig(cfg, "ids.rule_paths", paths)
	}

	body, err := yaml.Marshal(cfg)
	if err != nil {
		return AgentConfigOutput{}, errors.New(field.InternalError(specPath, err).Error())
	}
	out := append([]byte("# Generated by synapse-operator from a SynapseAgent. Do not edit.\n"), body...)
	sum := sha256.Sum256(out)
	hash := hex.EncodeToString(sum[:])
	restartHash := agentRestartHash(cfg)
	// With the IDS off no worker reloads the file, so nothing is hot.
	if ids, _ := cfg["ids"].(map[string]any); ids["enabled"] == false {
		restartHash = hash
	}
	return AgentConfigOutput{YAML: out, Hash: hash, RestartHash: restartHash}, nil
}

// agentRestartHash hashes the config without the hot-reloadable IDS fields.
// It works on the tree, not on the text: a round trip through float64 would
// give two integers above 2^53 the same hash.
func agentRestartHash(cfg map[string]any) string {
	cp := copyConfigTree(cfg).(map[string]any)
	if ids, ok := cp["ids"].(map[string]any); ok {
		stripHotReloadIdsFields(ids)
	}
	if fw, ok := cp["firewall"].(map[string]any); ok {
		stripHotReloadIdsFields(idsSubtree(fw, "ids"))
	}
	stripHotDetections(cp)
	body, err := yaml.Marshal(cp)
	if err != nil {
		// The same tree marshalled for the output, so this does not happen;
		// an unstable hash only costs a restart.
		return ""
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

// stripHotDetections removes east_west.detections.enabled, which Synapse
// applies on a config reload. The maps it leaves empty go too, so a config
// without the key hashes as one that never had it.
func stripHotDetections(cfg map[string]any) {
	ew, _ := cfg["east_west"].(map[string]any)
	det, _ := ew["detections"].(map[string]any)
	if det == nil {
		return
	}
	delete(det, "enabled")
	if len(det) == 0 {
		delete(ew, "detections")
	}
	if len(ew) == 0 {
		delete(cfg, "east_west")
	}
}

func copyConfigTree(v any) any {
	switch v := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, e := range v {
			out[k] = copyConfigTree(e)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, e := range v {
			out[i] = copyConfigTree(e)
		}
		return out
	default:
		return v
	}
}

// observerConfigKeys are the capture.* keys of the east-west observer, in the
// order they are rendered.
var observerConfigKeys = []string{"observe_interfaces", "observe_egress_interfaces", "observe_mode", "observe_pod_veths"}

// agentObserverSettings is the capture.observe_* settings the spec writes: the
// preset named by spec.capture.cni, with each typed observe field replacing
// the key it names. A key the spec does not write is absent.
func agentObserverSettings(c *synapsev1alpha1.AgentCaptureSpec) map[string]any {
	out := map[string]any{}
	if c == nil {
		return out
	}
	switch c.CNI {
	case "cilium":
		out["observe_interfaces"] = []string{"cilium_vxlan"}
		out["observe_egress_interfaces"] = []string{"auto"}
		out["observe_mode"] = "tcx"
	case "bridge":
		out["observe_interfaces"] = []string{"cni0"}
		out["observe_egress_interfaces"] = []string{"auto"}
		out["observe_mode"] = "tcx"
		out["observe_pod_veths"] = true
	}
	if len(c.ObserveInterfaces) > 0 {
		out["observe_interfaces"] = slices.Clone(c.ObserveInterfaces)
	}
	if len(c.ObserveEgressInterfaces) > 0 {
		out["observe_egress_interfaces"] = slices.Clone(c.ObserveEgressInterfaces)
	}
	if c.ObserveMode != "" {
		out["observe_mode"] = c.ObserveMode
	}
	if c.ObservePodVeths != nil {
		out["observe_pod_veths"] = *c.ObservePodVeths
	}
	return out
}

// checkObserverConflicts refuses a raw capture.observe_* key that the spec
// also writes. A raw key the spec leaves alone is passed through.
func checkObserverConflicts(written map[string]any, c *synapsev1alpha1.AgentCaptureSpec, raw map[string]any, specPath *field.Path) field.ErrorList {
	typedField := map[string]string{
		"observe_interfaces":        "observeInterfaces",
		"observe_egress_interfaces": "observeEgressInterfaces",
		"observe_mode":              "observeMode",
		"observe_pod_veths":         "observePodVeths",
	}
	var owned []ownedConfigKey
	for _, key := range observerConfigKeys {
		if _, ok := written[key]; !ok {
			continue
		}
		hint := "use spec.capture." + typedField[key] + ", or remove it from spec.capture"
		if !typedSet(c, key) {
			hint = "spec.capture.cni " + c.CNI + " sets it; use spec.capture." + typedField[key] + " to change it, or remove it from spec.config"
		}
		owned = append(owned, ownedConfigKey{"capture." + key, hint})
	}
	return checkOwnedConfigKeysIn(owned, raw, specPath.Child("config"))
}

// typedSet reports whether the typed observe field for a capture.observe_* key
// is set, so the preset is not blamed for a key the field wrote.
func typedSet(c *synapsev1alpha1.AgentCaptureSpec, key string) bool {
	switch key {
	case "observe_interfaces":
		return len(c.ObserveInterfaces) > 0
	case "observe_egress_interfaces":
		return len(c.ObserveEgressInterfaces) > 0
	case "observe_mode":
		return c.ObserveMode != ""
	default:
		return c.ObservePodVeths != nil
	}
}
