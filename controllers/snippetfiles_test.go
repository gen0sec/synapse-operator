package controllers

import (
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

func TestSnippetFileName(t *testing.T) {
	a := snippetFileName("flow", 0, "main.lua", []byte("return 1"))
	if again := snippetFileName("flow", 0, "main.lua", []byte("return 1")); again != a {
		t.Errorf("the same content gave %q and %q", a, again)
	}
	if changed := snippetFileName("flow", 0, "main.lua", []byte("return 2")); changed == a {
		t.Errorf("a different content kept the name %q", a)
	}
	if moved := snippetFileName("flow", 1, "main.lua", []byte("return 1")); moved == a {
		t.Errorf("another index kept the name %q", a)
	}
	if !strings.HasPrefix(a, "axon.flow.0.main.") || !strings.HasSuffix(a, ".lua") {
		t.Errorf("name = %q, want axon.flow.0.main.<hash>.lua", a)
	}
	if got := len(strings.TrimSuffix(strings.TrimPrefix(a, "axon.flow.0.main."), ".lua")); got != 12 {
		t.Errorf("the hash in %q is %d characters, want 12", a, got)
	}
	// A key without the .lua suffix keeps its whole name as the stem.
	if got := snippetFileName("flow", 2, "custom", []byte("x")); !strings.HasPrefix(got, "axon.flow.2.custom.") {
		t.Errorf("name = %q", got)
	}
	// Anything outside the characters of a file name is replaced.
	if got := snippetFileName("flow", 0, "a b/c:d.lua", []byte("x")); !strings.HasPrefix(got, "axon.flow.0.a_b_c_d.") {
		t.Errorf("name = %q, want the stem sanitised to a_b_c_d", got)
	}
	// Secret keys may be 253 characters long; the name has to stay a valid key.
	if got := snippetFileName("flow", 15, strings.Repeat("k", 253), []byte("x")); len(got) > 253 {
		t.Errorf("name is %d characters long, a Secret key may have 253", len(got))
	}
}

func withSnippet(configMap string, keys ...string) func(*synapsev1alpha1.SynapseAgentSpec) {
	return func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.Snippet = &synapsev1alpha1.AgentSnippet{FlowByAxon: synapsev1alpha1.SnippetPhase{
			ConfigMapRef: synapsev1alpha1.ObjectNameReference{Name: configMap},
			Keys:         keys,
		}}
	}
}

func TestRenderAgentConfig_Snippet(t *testing.T) {
	files := []string{"axon.flow.0.a.0123456789ab.lua", "axon.flow.1.b.ba9876543210.lua"}
	in := AgentConfigInput{Agent: agentForConfig(withSnippet("snips", "a.lua", "b.lua")), SnippetFiles: files}
	rulesGolden(t, "snippet", renderAgentOK(t, in).YAML)

	tree := agentTree(t, in)
	wantAt(t, tree, "snippet.enabled", true)
	wantList(t, tree, "snippet.flow_by_axon.files", []any{"/etc/synapse/config/" + files[0], "/etc/synapse/config/" + files[1]})

	t.Run("unset renders no snippet key", func(t *testing.T) {
		wantAbsent(t, agentTree(t, AgentConfigInput{Agent: agentForConfig()}), "snippet")
	})
	t.Run("the rest of spec.config.snippet passes through", func(t *testing.T) {
		raw := `{"snippet": {"required": true, "deadline_ms": 20, "flow_by_axon": {"deadline_ms": 5, "instruction_limit": 1000}, "access_by_axon": {"block": "return"}}}`
		tr := agentTree(t, AgentConfigInput{Agent: agentForConfig(withSnippet("snips", "a.lua"), agentRawConfig(raw)), SnippetFiles: files[:1]})
		wantAt(t, tr, "snippet.required", true)
		wantAt(t, tr, "snippet.deadline_ms", float64(20))
		wantAt(t, tr, "snippet.flow_by_axon.deadline_ms", float64(5))
		wantAt(t, tr, "snippet.flow_by_axon.instruction_limit", float64(1000))
		wantAt(t, tr, "snippet.access_by_axon.block", "return")
		wantAt(t, tr, "snippet.enabled", true)
	})
	t.Run("with spec.snippet unset nothing is owned", func(t *testing.T) {
		raw := `{"snippet": {"enabled": true, "flow_by_axon": {"file": "/x.lua"}}}`
		tr := agentTree(t, AgentConfigInput{Agent: agentForConfig(agentRawConfig(raw))})
		wantAt(t, tr, "snippet.enabled", true)
		wantAt(t, tr, "snippet.flow_by_axon.file", "/x.lua")
	})
	t.Run("a raw key beside the typed field is refused", func(t *testing.T) {
		for key, raw := range map[string]string{
			"snippet.enabled":            `{"snippet": {"enabled": false}}`,
			"snippet.flow_by_axon.file":  `{"snippet": {"flow_by_axon": {"file": "/x.lua"}}}`,
			"snippet.flow_by_axon.files": `{"snippet": {"flow_by_axon": {"files": ["/x.lua"]}}}`,
			"snippet.flow_by_axon.block": `{"snippet": {"flow_by_axon": {"block": "return"}}}`,
		} {
			_, err := RenderAgentConfig(AgentConfigInput{Agent: agentForConfig(withSnippet("snips", "a.lua"), agentRawConfig(raw)), SnippetFiles: files[:1]})
			if err == nil || !strings.Contains(err.Error(), "spec.config."+key) || !strings.Contains(err.Error(), "spec.snippet") {
				t.Errorf("%s: err = %v, want it to refuse spec.config.%s and point to spec.snippet", key, err, key)
			}
		}
	})
	t.Run("a typed snippet with no files is an error", func(t *testing.T) {
		if _, err := RenderAgentConfig(AgentConfigInput{Agent: agentForConfig(withSnippet("snips", "a.lua"))}); err == nil {
			t.Error("rendered `files: []`, which Synapse refuses")
		}
	})
	t.Run("a new file name rolls the pods", func(t *testing.T) {
		render := func(name string) AgentConfigOutput {
			return renderAgentOK(t, AgentConfigInput{Agent: agentForConfig(withSnippet("snips", "a.lua")), SnippetFiles: []string{name}})
		}
		one, two := render("axon.flow.0.a.000000000001.lua"), render("axon.flow.0.a.000000000002.lua")
		if one.RestartHash == two.RestartHash || one.Hash == two.Hash {
			t.Error("a changed snippet file did not change the config and the restart hash")
		}
	})
}

func TestAgent_SnippetFromConfigMap(t *testing.T) {
	e := newAgentEnv(t)
	cm := e.ruleConfigMap("snips", map[string]string{"a.lua": "return 1", "b.lua": "return 2", "unused.lua": "x"})
	a := e.running(withSnippet("snips", "b.lua", "a.lua"))
	wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)

	secret, ds := e.configSecret(), e.daemonSet()
	var keys []string
	for k := range secret.Data {
		if strings.HasPrefix(k, "axon.flow.") {
			keys = append(keys, k)
		}
	}
	if len(keys) != 2 {
		t.Fatalf("snippet keys of the Secret = %v, want two", keys)
	}
	cfg := e.config()
	ib, ia := strings.Index(cfg, "/etc/synapse/config/axon.flow.0.b."), strings.Index(cfg, "/etc/synapse/config/axon.flow.1.a.")
	if ib < 0 || ia < 0 || ib > ia {
		t.Errorf("files are not listed in the order of keys:\n%s", cfg)
	}
	for _, k := range keys {
		if want := map[bool]string{true: "return 2", false: "return 1"}[strings.HasPrefix(k, "axon.flow.0.")]; string(secret.Data[k]) != want {
			t.Errorf("%s holds %q, want %q", k, secret.Data[k], want)
		}
	}

	change(t, e.k8s, cm, func() { cm.Data["a.lua"] = "return 3" })
	e.reconcile(a)
	after := e.daemonSet()
	if after.Spec.Template.Annotations[agentRestartHashAnnotation] == ds.Spec.Template.Annotations[agentRestartHashAnnotation] {
		t.Error("an edit of a snippet did not change the restart hash")
	}
	now := e.configSecret()
	changed := 0
	for k := range now.Data {
		if strings.HasPrefix(k, "axon.flow.") {
			if _, was := secret.Data[k]; !was {
				changed++
			}
		}
	}
	if changed != 1 {
		t.Errorf("%d snippet file names are new after the edit, want 1", changed)
	}
	if now.UID != secret.UID {
		t.Error("the config Secret was replaced")
	}
}

func TestAgent_SnippetSourceNotFound(t *testing.T) {
	e := newAgentEnv(t)
	a := e.agent(withSnippet("late", "a.lua"))
	e.reconcile(a)
	c := wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionFalse, ReasonSnippetSourceNotFound)
	if !strings.Contains(c.Message, `"late"`) || !strings.Contains(c.Message, "spec.snippet.flowByAxon") {
		t.Errorf("message: %s", c.Message)
	}
	e.wantNothingApplied()

	e.ruleConfigMap("late", map[string]string{"a.lua": "return 1"})
	e.reconcile(a)
	wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
}

func TestAgent_SnippetMissingSourceKeepsWhatRuns(t *testing.T) {
	e := newAgentEnv(t)
	cm := e.ruleConfigMap("snips", map[string]string{"a.lua": "return 1"})
	a := e.running(withSnippet("snips", "a.lua"))
	secret, ds := e.configSecret(), e.daemonSet()

	if err := e.k8s.Delete(e.ctx, cm); err != nil {
		t.Fatal(err)
	}
	e.reconcile(a)
	wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionFalse, ReasonSnippetSourceNotFound)
	if e.configSecret().ResourceVersion != secret.ResourceVersion || e.daemonSet().ResourceVersion != ds.ResourceVersion {
		t.Error("the Secret or the DaemonSet was written although the source is missing")
	}
}

func TestAgent_SnippetKeyNotFound(t *testing.T) {
	e := newAgentEnv(t)
	e.ruleConfigMap("snips", map[string]string{"a.lua": "return 1"})
	a := e.agent(withSnippet("snips", "a.lua", "missing.lua"))
	e.reconcile(a)
	c := wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionFalse, ReasonSnippetKeyNotFound)
	if !strings.Contains(c.Message, `"missing.lua"`) || !strings.Contains(c.Message, `"snips"`) {
		t.Errorf("message: %s", c.Message)
	}
	e.wantNothingApplied()
}

func TestAgent_SnippetTooLarge(t *testing.T) {
	e := newAgentEnv(t)
	e.ruleConfigMap("snips", map[string]string{"a.lua": strings.Repeat("x", 256<<10+1)})
	a := e.agent(withSnippet("snips", "a.lua"))
	e.reconcile(a)
	c := wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionFalse, ReasonSnippetTooLarge)
	if !strings.Contains(c.Message, `"a.lua"`) || !strings.Contains(c.Message, "256 KiB") {
		t.Errorf("message: %s", c.Message)
	}
	e.wantNothingApplied()

	// Exactly at the limit is fine.
	e.ruleConfigMap("ok", map[string]string{"a.lua": strings.Repeat("x", 256<<10)})
	e.edit(a, withSnippet("ok", "a.lua"))
	e.reconcile(a)
	wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
}

// The snippet files share the config Secret with config.yaml and the rules.
func TestAgent_SnippetsAndRulesTogetherAreTooLarge(t *testing.T) {
	e := newAgentEnv(t)
	e.ruleConfigMap("rules", map[string]string{"a.rules": strings.Repeat("x", 800<<10)})
	e.ruleConfigMap("snips", map[string]string{"a.lua": strings.Repeat("y", 200<<10)})
	a := e.agent(rulesFrom(fromConfigMap("rules")), withSnippet("snips", "a.lua"))
	e.reconcile(a)
	c := wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionFalse, ReasonSnippetTooLarge)
	if !strings.Contains(c.Message, "snippet files") {
		t.Errorf("message: %s", c.Message)
	}
	e.wantNothingApplied()
}

func TestAgent_SnippetRefusesARawKey(t *testing.T) {
	e := newAgentEnv(t)
	e.ruleConfigMap("snips", map[string]string{"a.lua": "return 1"})
	a := e.agent(withSnippet("snips", "a.lua"), func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.Config = &runtime.RawExtension{Raw: []byte(`{"snippet": {"flow_by_axon": {"file": "/x.lua"}}}`)}
	})
	e.reconcile(a)
	wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionFalse, ReasonInvalidConfig)
	e.wantNothingApplied()
}
