package controllers

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kptr "k8s.io/utils/ptr"
	"sigs.k8s.io/yaml"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// agentForConfig is a SynapseAgent with the smallest spec the API accepts.
func agentForConfig(mutate ...func(*synapsev1alpha1.SynapseAgentSpec)) *synapsev1alpha1.SynapseAgent {
	a := &synapsev1alpha1.SynapseAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "node-agent", Namespace: "synapse-os"},
		Spec:       synapsev1alpha1.SynapseAgentSpec{Image: "example.test/synapse:1.0.0"},
	}
	for _, m := range mutate {
		m(&a.Spec)
	}
	return a
}

func withEve(e synapsev1alpha1.EveLogSpec) func(*synapsev1alpha1.SynapseAgentSpec) {
	return func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.Logging = &synapsev1alpha1.AgentLoggingSpec{Eve: &e}
	}
}

func withBaseline(b synapsev1alpha1.EdgeBaselineSpec) func(*synapsev1alpha1.SynapseAgentSpec) {
	return func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.EastWest = &synapsev1alpha1.AgentEastWestSpec{Baseline: &b}
	}
}

func withDetections(enabled bool) func(*synapsev1alpha1.SynapseAgentSpec) {
	return func(s *synapsev1alpha1.SynapseAgentSpec) {
		if s.EastWest == nil {
			s.EastWest = &synapsev1alpha1.AgentEastWestSpec{}
		}
		s.EastWest.Detections = &synapsev1alpha1.AgentDetectionsSpec{Enabled: &enabled}
	}
}

func withTags(tags, exclude []string) func(*synapsev1alpha1.SynapseAgentSpec) {
	return func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.Tags = tags
		s.ExcludeTags = exclude
	}
}

func agentRawConfig(json string) func(*synapsev1alpha1.SynapseAgentSpec) {
	return func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.Config = &runtime.RawExtension{Raw: []byte(json)}
	}
}

func renderAgentOK(t *testing.T, in AgentConfigInput) AgentConfigOutput {
	t.Helper()
	out, err := RenderAgentConfig(in)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	if len(out.YAML) == 0 || out.Hash == "" || out.RestartHash == "" {
		t.Fatalf("render returned no config (yaml %d bytes, hash %q, restart hash %q)", len(out.YAML), out.Hash, out.RestartHash)
	}
	return out
}

func agentTree(t *testing.T, in AgentConfigInput) map[string]any {
	t.Helper()
	var tree map[string]any
	if err := yaml.Unmarshal(renderAgentOK(t, in).YAML, &tree); err != nil {
		t.Fatalf("output is not YAML: %v", err)
	}
	return tree
}

func TestRenderAgentConfig_Golden(t *testing.T) {
	cases := map[string]AgentConfigInput{
		"minimal": {Agent: agentForConfig()},
		"typed-fields": {
			APIKey: "k-123",
			Agent: agentForConfig(func(s *synapsev1alpha1.SynapseAgentSpec) {
				s.Logging = &synapsev1alpha1.AgentLoggingSpec{Level: "debug"}
				s.Platform = &synapsev1alpha1.AgentPlatformSpec{
					APIKeySecretRef: &synapsev1alpha1.SecretKeyReference{Name: "synapse-credentials", Key: "API_KEY"},
					Identity:        &synapsev1alpha1.AgentIdentitySpec{Enabled: boolPtr(true), Cluster: "prod-eu"},
				}
				s.Capture = &synapsev1alpha1.AgentCaptureSpec{Interfaces: []string{"eth0", "eth1"}}
				s.IDS = &synapsev1alpha1.AgentIDSSpec{Enabled: boolPtr(true), EnforceBlock: boolPtr(true)}
			}),
		},
		"raw-config": {Agent: agentForConfig(agentRawConfig(`{
			"telemetry": {"enabled": true, "otlp": {"endpoint": "http://collector:4317"}},
			"ids": {"rule_paths": ["/etc/rules/*.rules"], "address_vars": {"CUSTOM": "10.1.0.0/16"}},
			"daemon": {"working_directory": null},
			"platform": {"identity": {"url": "https://example.test/identity.mmdb"}}
		}`))},
		"east-west": {Agent: agentForConfig(func(s *synapsev1alpha1.SynapseAgentSpec) {
			s.Platform = &synapsev1alpha1.AgentPlatformSpec{
				Identity:    &synapsev1alpha1.AgentIdentitySpec{Enabled: boolPtr(true)},
				PolicyEdges: &synapsev1alpha1.AgentPolicyEdgesSpec{Enabled: boolPtr(true)},
			}
		})},
		"tags":       {Agent: agentForConfig(withTags([]string{"web-*", "db"}, []string{"canary"}))},
		"cni-cilium": {Agent: agentForConfig(withCapture(synapsev1alpha1.AgentCaptureSpec{CNI: "cilium"}))},
		"cni-bridge": {Agent: agentForConfig(withCapture(synapsev1alpha1.AgentCaptureSpec{CNI: "bridge"}))},
		"cni-override": {Agent: agentForConfig(withCapture(synapsev1alpha1.AgentCaptureSpec{
			CNI:                     "bridge",
			ObserveInterfaces:       []string{"flannel.1", "cni0"},
			ObserveEgressInterfaces: []string{"bond0"},
			ObserveMode:             "af_packet",
			ObservePodVeths:         boolPtr(false),
		}))},
		"home-net": {
			HomeNet: "[10.42.0.0/16,192.168.1.5/32]",
			Agent: agentForConfig(func(s *synapsev1alpha1.SynapseAgentSpec) {
				s.IDS = &synapsev1alpha1.AgentIDSSpec{HomeNet: []string{"10.0.0.0/8", "fd00::/8"}}
			}),
		},
		"edge-baseline": {Agent: agentForConfig(withBaseline(synapsev1alpha1.EdgeBaselineSpec{
			Enabled: true, LearningSeconds: kptr.To(int64(7200)), NewEdgeTTLSeconds: kptr.To(int64(120)),
		}))},
		"eve-stdout": {Agent: agentForConfig(withEve(synapsev1alpha1.EveLogSpec{Enabled: true}))},
		"eve-stderr": {Agent: agentForConfig(withEve(synapsev1alpha1.EveLogSpec{Enabled: true, Output: "stderr"}))},
		"eve-file": {Agent: agentForConfig(withEve(synapsev1alpha1.EveLogSpec{
			Enabled: true, Output: "file", HostPath: "/var/log/synapse-agents", EventTypes: []string{"stats", "alert"},
		}))},
		"scalars-survive": {Agent: agentForConfig(agentRawConfig(`{
			"ids": {"max_flows": 18446744073709551615, "flow_timeout_secs": 9007199254740993},
			"telemetry": {"resource": {"attributes": {"a": "yes", "b": "null", "c": "1e3", "d": "0x10", "e": "007", "f": ""}}}
		}`))},
	}
	for name, in := range cases {
		t.Run(name, func(t *testing.T) {
			got := renderAgentOK(t, in).YAML
			path := filepath.Join("testdata", "agentconfig", name+".yaml")
			if *updateGolden {
				if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, got, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			want, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("%v (run with -update-golden to create it)", err)
			}
			if string(got) != string(want) {
				t.Errorf("output differs from %s (run with -update-golden if the change is intended)\n--- got ---\n%s--- want ---\n%s", path, got, want)
			}
		})
	}
}

func TestRenderAgentConfig_ScalarsKeepTheirValueAndType(t *testing.T) {
	in := AgentConfigInput{Agent: agentForConfig(agentRawConfig(`{
		"ids": {"max_flows": 18446744073709551615, "flow_timeout_secs": 9007199254740993},
		"telemetry": {"resource": {"attributes": {"a": "yes", "b": "null", "c": "1e3", "d": "0x10", "e": "007", "f": ""}}}
	}`))}
	text := string(renderAgentOK(t, in).YAML)
	for _, line := range []string{"max_flows: 18446744073709551615\n", "flow_timeout_secs: 9007199254740993\n"} {
		if !strings.Contains(text, line) {
			t.Errorf("output lacks %q:\n%s", line, text)
		}
	}
	tree := agentTree(t, in)
	for key, want := range map[string]string{"a": "yes", "b": "null", "c": "1e3", "d": "0x10", "e": "007", "f": ""} {
		wantAt(t, tree, "telemetry.resource.attributes."+key, want)
	}
}

func TestRenderAgentConfig_TypedFieldsAndInputs(t *testing.T) {
	tree := agentTree(t, AgentConfigInput{Agent: agentForConfig()})
	wantAt(t, tree, "mode", "agent")
	wantAt(t, tree, "daemon.enabled", false)
	wantAt(t, tree, "network.iface", "auto")
	wantAt(t, tree, "logging.level", "info")
	wantAbsent(t, tree, "ids.address_vars.HOME_NET")
	wantAbsent(t, tree, "platform.api_key")
	wantAbsent(t, tree, "geoip")
	wantAbsent(t, tree, "proxy")

	// capture.interfaces replaces iface, so only one key names the interfaces.
	tree = agentTree(t, AgentConfigInput{Agent: agentForConfig(func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.Capture = &synapsev1alpha1.AgentCaptureSpec{Interfaces: []string{"eth0"}}
	})})
	wantAbsent(t, tree, "network.iface")
	if got, _ := at(tree, "network.ifaces"); fmt.Sprint(got) != "[eth0]" {
		t.Errorf("network.ifaces = %v, want [eth0]", got)
	}

	// The typed homeNet wins over the computed one.
	tree = agentTree(t, AgentConfigInput{HomeNet: "[1.2.3.4/32]", Agent: agentForConfig(func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.IDS = &synapsev1alpha1.AgentIDSSpec{HomeNet: []string{"10.0.0.0/8"}}
	})})
	wantAt(t, tree, "ids.address_vars.HOME_NET", "[10.0.0.0/8]")
	tree = agentTree(t, AgentConfigInput{HomeNet: "[1.2.3.4/32]", Agent: agentForConfig()})
	wantAt(t, tree, "ids.address_vars.HOME_NET", "[1.2.3.4/32]")
	wantAt(t, tree, "ids.address_vars.EXTERNAL_NET", "!$HOME_NET")
}

func TestRenderAgentConfig_Eve(t *testing.T) {
	t.Run("disabled gives the bytes of no block", func(t *testing.T) {
		none := renderAgentOK(t, AgentConfigInput{Agent: agentForConfig()})
		off := renderAgentOK(t, AgentConfigInput{Agent: agentForConfig(withEve(synapsev1alpha1.EveLogSpec{Enabled: false, Output: "file"}))})
		if string(none.YAML) != string(off.YAML) || none.Hash != off.Hash || none.RestartHash != off.RestartHash {
			t.Errorf("a disabled EVE block changes the render:\n%s", off.YAML)
		}
	})
	t.Run("types render sorted and only when set", func(t *testing.T) {
		tree := agentTree(t, AgentConfigInput{Agent: agentForConfig(withEve(synapsev1alpha1.EveLogSpec{Enabled: true, EventTypes: []string{"stats", "alert"}}))})
		if got, _ := at(tree, "logging.eve_log.event_types"); fmt.Sprint(got) != "[alert stats]" {
			t.Errorf("event_types = %v, want [alert stats]", got)
		}
		tree = agentTree(t, AgentConfigInput{Agent: agentForConfig(withEve(synapsev1alpha1.EveLogSpec{Enabled: true}))})
		wantAbsent(t, tree, "logging.eve_log.event_types")
	})
	t.Run("stdout to stderr moves RestartHash", func(t *testing.T) {
		out := renderAgentOK(t, AgentConfigInput{Agent: agentForConfig(withEve(synapsev1alpha1.EveLogSpec{Enabled: true, Output: "stdout"}))})
		err := renderAgentOK(t, AgentConfigInput{Agent: agentForConfig(withEve(synapsev1alpha1.EveLogSpec{Enabled: true, Output: "stderr"}))})
		if out.RestartHash == err.RestartHash || out.Hash == err.Hash {
			t.Error("switching the EVE output did not change the hashes")
		}
	})
}

func TestRenderAgentConfig_EdgeBaseline(t *testing.T) {
	const keys = "east_west.baseline."
	t.Run("unset renders no baseline key", func(t *testing.T) {
		tree := agentTree(t, AgentConfigInput{Agent: agentForConfig()})
		wantAbsent(t, tree, "east_west")
	})
	t.Run("enabled renders the file and no window", func(t *testing.T) {
		tree := agentTree(t, AgentConfigInput{Agent: agentForConfig(withBaseline(synapsev1alpha1.EdgeBaselineSpec{Enabled: true}))})
		wantAt(t, tree, keys+"enabled", true)
		wantAt(t, tree, keys+"path", "/var/lib/synapse-baseline/edge-baseline.bin")
		wantAbsent(t, tree, keys+"learning_secs")
		wantAbsent(t, tree, keys+"new_edge_ttl_secs")
	})
	t.Run("each window renders alone", func(t *testing.T) {
		tree := agentTree(t, AgentConfigInput{Agent: agentForConfig(withBaseline(synapsev1alpha1.EdgeBaselineSpec{Enabled: true, LearningSeconds: kptr.To(int64(7200))}))})
		wantAt(t, tree, keys+"learning_secs", float64(7200))
		wantAbsent(t, tree, keys+"new_edge_ttl_secs")
		tree = agentTree(t, AgentConfigInput{Agent: agentForConfig(withBaseline(synapsev1alpha1.EdgeBaselineSpec{Enabled: true, NewEdgeTTLSeconds: kptr.To(int64(120))}))})
		wantAt(t, tree, keys+"new_edge_ttl_secs", float64(120))
		wantAbsent(t, tree, keys+"learning_secs")
	})
	t.Run("disabled renders enabled false and nothing else", func(t *testing.T) {
		tree := agentTree(t, AgentConfigInput{Agent: agentForConfig(withBaseline(synapsev1alpha1.EdgeBaselineSpec{Enabled: false, LearningSeconds: kptr.To(int64(7200))}))})
		wantAt(t, tree, keys+"enabled", false)
		wantAbsent(t, tree, keys+"path")
		wantAbsent(t, tree, keys+"learning_secs")
	})
	t.Run("a raw baseline passes through while the struct is unset", func(t *testing.T) {
		tree := agentTree(t, AgentConfigInput{Agent: agentForConfig(agentRawConfig(
			`{"east_west": {"baseline": {"enabled": true, "path": "/var/lib/x/b.bin", "learning_secs": 5000, "new_edge_ttl_secs": 90}}}`))})
		wantAt(t, tree, keys+"enabled", true)
		wantAt(t, tree, keys+"path", "/var/lib/x/b.bin")
		wantAt(t, tree, keys+"learning_secs", float64(5000))
		wantAt(t, tree, keys+"new_edge_ttl_secs", float64(90))
	})
	t.Run("a raw key beside the struct is refused, whatever the struct says", func(t *testing.T) {
		for _, enabled := range []bool{true, false} {
			for _, key := range []string{"enabled", "path", "learning_secs", "new_edge_ttl_secs"} {
				raw := fmt.Sprintf(`{"east_west": {"baseline": {%q: 1}}}`, key)
				_, err := RenderAgentConfig(AgentConfigInput{Agent: agentForConfig(
					withBaseline(synapsev1alpha1.EdgeBaselineSpec{Enabled: enabled}), agentRawConfig(raw))})
				if err == nil {
					t.Fatalf("enabled=%v: raw %s was accepted", enabled, key)
				}
				if want := "spec.config.east_west.baseline." + key; !strings.Contains(err.Error(), want) || !strings.Contains(err.Error(), "spec.eastWest.baseline") {
					t.Errorf("err = %v, want it to name %s and spec.eastWest.baseline", err, want)
				}
			}
		}
	})
	t.Run("a raw sibling key of the baseline passes through beside the struct", func(t *testing.T) {
		tree := agentTree(t, AgentConfigInput{Agent: agentForConfig(
			withBaseline(synapsev1alpha1.EdgeBaselineSpec{Enabled: true}), agentRawConfig(`{"east_west": {"other": 1}}`))})
		wantAt(t, tree, "east_west.other", float64(1))
		wantAt(t, tree, keys+"enabled", true)
	})
	t.Run("every key moves RestartHash", func(t *testing.T) {
		base := renderAgentOK(t, AgentConfigInput{Agent: agentForConfig(withBaseline(synapsev1alpha1.EdgeBaselineSpec{Enabled: true}))})
		for name, b := range map[string]synapsev1alpha1.EdgeBaselineSpec{
			"learning": {Enabled: true, LearningSeconds: kptr.To(int64(7200))},
			"ttl":      {Enabled: true, NewEdgeTTLSeconds: kptr.To(int64(120))},
			"disabled": {Enabled: false},
		} {
			out := renderAgentOK(t, AgentConfigInput{Agent: agentForConfig(withBaseline(b))})
			if out.RestartHash == base.RestartHash || out.Hash == base.Hash {
				t.Errorf("%s: the hashes did not change", name)
			}
		}
		none := renderAgentOK(t, AgentConfigInput{Agent: agentForConfig()})
		if none.RestartHash == base.RestartHash {
			t.Error("turning the baseline on did not change RestartHash")
		}
	})
}

func TestRenderAgentConfig_OwnedKeys(t *testing.T) {
	cases := map[string]struct{ raw, path, hint string }{
		"mode":                      {`{"mode": "proxy"}`, "spec.config.mode", "agent mode"},
		"daemon.enabled":            {`{"daemon": {"enabled": true}}`, "spec.config.daemon.enabled", "foreground"},
		"proxy":                     {`{"proxy": {"h2c": true}}`, "spec.config.proxy", "SynapseProxy"},
		"pingora":                   {`{"pingora": {}}`, "spec.config.pingora", "SynapseProxy"},
		"arxignis":                  {`{"arxignis": {}}`, "spec.config.arxignis", "platform"},
		"firewall.ids":              {`{"firewall": {"ids": {"enabled": true}}}`, "spec.config.firewall.ids", "ids"},
		"logging.level":             {`{"logging": {"level": "debug"}}`, "spec.config.logging.level", "spec.logging.level"},
		"logging.eve_log":           {`{"logging": {"eve_log": {"file": "/tmp/x"}}}`, "spec.config.logging.eve_log", "spec.logging.eve"},
		"logging.eve_log.enabled":   {`{"logging": {"eve_log": {"enabled": true}}}`, "spec.config.logging.eve_log", "spec.logging.eve"},
		"platform.api_key":          {`{"platform": {"api_key": "k"}}`, "spec.config.platform.api_key", "apiKeySecretRef"},
		"platform.identity.enabled": {`{"platform": {"identity": {"enabled": true}}}`, "spec.config.platform.identity.enabled", "spec.platform.identity.enabled"},
		"platform.identity.cluster": {`{"platform": {"identity": {"cluster": "c"}}}`, "spec.config.platform.identity.cluster", "spec.platform.identity.cluster"},
		"network.ifaces":            {`{"network": {"ifaces": ["eth0"]}}`, "spec.config.network.ifaces", "spec.capture.interfaces"},
		"ids.enabled":               {`{"ids": {"enabled": false}}`, "spec.config.ids.enabled", "spec.ids.enabled"},
		"ids.enforce_block":         {`{"ids": {"enforce_block": true}}`, "spec.config.ids.enforce_block", "spec.ids.enforceBlock"},
		"ids.address_vars.HOME_NET": {`{"ids": {"address_vars": {"HOME_NET": "[10.0.0.0/8]"}}}`, "spec.config.ids.address_vars.HOME_NET", "spec.ids.homeNet"},
		"tags":                      {`{"tags": ["a"]}`, "spec.config.tags", "spec.tags"},
		"exclude_tags":              {`{"exclude_tags": ["a"]}`, "spec.config.exclude_tags", "spec.excludeTags"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := RenderAgentConfig(AgentConfigInput{Agent: agentForConfig(agentRawConfig(c.raw))})
			if err == nil {
				t.Fatal("render accepted an owned key")
			}
			if !strings.Contains(err.Error(), c.path) || !strings.Contains(err.Error(), c.hint) {
				t.Errorf("err = %v, want it to name %s and say %q", err, c.path, c.hint)
			}
		})
	}

	t.Run("network.ip_version passes through", func(t *testing.T) {
		tree := agentTree(t, AgentConfigInput{Agent: agentForConfig(agentRawConfig(`{"network": {"ip_version": "ipv4"}}`))})
		wantAt(t, tree, "network.ip_version", "ipv4")
	})

	t.Run("ids.address_vars.CUSTOM is allowed", func(t *testing.T) {
		tree := agentTree(t, AgentConfigInput{Agent: agentForConfig(agentRawConfig(`{"ids": {"address_vars": {"CUSTOM": "10.1.0.0/16"}}}`))})
		wantAt(t, tree, "ids.address_vars.CUSTOM", "10.1.0.0/16")
		wantAt(t, tree, "ids.address_vars.EXTERNAL_NET", "!$HOME_NET")
	})
}

func TestRenderAgentConfig_APIKey(t *testing.T) {
	withRef := func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.Platform = &synapsev1alpha1.AgentPlatformSpec{
			APIKeySecretRef: &synapsev1alpha1.SecretKeyReference{Name: "creds", Key: "API_KEY"},
		}
	}
	for name, key := range map[string]string{"empty": "", "whitespace": " \n\t", "not a token": "abc def"} {
		t.Run(name, func(t *testing.T) {
			_, err := RenderAgentConfig(AgentConfigInput{APIKey: key, Agent: agentForConfig(withRef)})
			if err == nil || !strings.Contains(err.Error(), "spec.platform.apiKeySecretRef") {
				t.Fatalf("err = %v, want it to name spec.platform.apiKeySecretRef", err)
			}
			if key != "" && strings.Contains(err.Error(), "abc") {
				t.Errorf("err repeats the key: %v", err)
			}
		})
	}

	t.Run("trailing newline is trimmed", func(t *testing.T) {
		tree := agentTree(t, AgentConfigInput{APIKey: "k-123\n", Agent: agentForConfig(withRef)})
		wantAt(t, tree, "platform.api_key", "k-123")
	})
	t.Run("ignored without a reference", func(t *testing.T) {
		wantAbsent(t, agentTree(t, AgentConfigInput{APIKey: "k-123", Agent: agentForConfig()}), "platform.api_key")
	})
}

func TestRenderAgentConfig_RestartHash(t *testing.T) {
	render := func(mutate ...func(*synapsev1alpha1.SynapseAgentSpec)) AgentConfigOutput {
		return renderAgentOK(t, AgentConfigInput{Agent: agentForConfig(mutate...)})
	}
	base := render()

	if again := render(); string(again.YAML) != string(base.YAML) || again.Hash != base.Hash || again.RestartHash != base.RestartHash {
		t.Error("two renders of the same input differ")
	}
	if base.Hash == base.RestartHash {
		t.Error("RestartHash equals Hash on a config that holds hot fields")
	}

	hot := map[string]func(*synapsev1alpha1.SynapseAgentSpec){
		"ids.rule_paths":        agentRawConfig(`{"ids": {"rule_paths": ["/other/*.rules"]}}`),
		"ids.address_vars":      agentRawConfig(`{"ids": {"address_vars": {"CUSTOM": "10.1.0.0/16"}}}`),
		"ids.port_vars":         agentRawConfig(`{"ids": {"port_vars": {"HTTP_PORTS": "80"}}}`),
		"ids.flow_timeout_secs": agentRawConfig(`{"ids": {"flow_timeout_secs": 99}}`),
		"ids.max_flows":         agentRawConfig(`{"ids": {"max_flows": 99}}`),
		"ids.enforce_block": func(s *synapsev1alpha1.SynapseAgentSpec) {
			s.IDS = &synapsev1alpha1.AgentIDSSpec{EnforceBlock: boolPtr(true)}
		},
		"ids.address_vars.HOME_NET": func(s *synapsev1alpha1.SynapseAgentSpec) {
			s.IDS = &synapsev1alpha1.AgentIDSSpec{HomeNet: []string{"10.0.0.0/8"}}
		},
	}
	for name, mutate := range hot {
		t.Run("hot "+name, func(t *testing.T) {
			got := render(mutate)
			if got.Hash == base.Hash {
				t.Fatal("Hash did not change")
			}
			if got.RestartHash != base.RestartHash {
				t.Error("RestartHash changed on a hot-reloadable field")
			}
		})
	}

	// Synapse reads the same six fields from the older firewall.ids too. The
	// render refuses that key, so the rendered file is edited instead.
	withFirewallIDS := func(field, value string) string {
		var tree map[string]any
		if err := yaml.Unmarshal(base.YAML, &tree); err != nil {
			t.Fatal(err)
		}
		fw, _ := tree["firewall"].(map[string]any)
		fw["ids"] = map[string]any{field: value}
		out, err := yaml.Marshal(tree)
		if err != nil {
			t.Fatal(err)
		}
		return string(out)
	}
	for _, f := range hotReloadIdsFields {
		t.Run("hot firewall.ids."+f, func(t *testing.T) {
			one, two := withFirewallIDS(f, "1"), withFirewallIDS(f, "2")
			if one == two {
				t.Fatal("the two inputs are the same")
			}
			if canonicalConfigSansHotReloadIds(one) != canonicalConfigSansHotReloadIds(two) {
				t.Errorf("firewall.ids.%s counts as a restart field", f)
			}
		})
	}

	restart := map[string]func(*synapsev1alpha1.SynapseAgentSpec){
		"logging.level": func(s *synapsev1alpha1.SynapseAgentSpec) {
			s.Logging = &synapsev1alpha1.AgentLoggingSpec{Level: "debug"}
		},
		"capture.interfaces": func(s *synapsev1alpha1.SynapseAgentSpec) {
			s.Capture = &synapsev1alpha1.AgentCaptureSpec{Interfaces: []string{"eth0"}}
		},
		"ids.enabled": func(s *synapsev1alpha1.SynapseAgentSpec) {
			s.IDS = &synapsev1alpha1.AgentIDSSpec{Enabled: boolPtr(false)}
		},
		"tags":         withTags([]string{"web"}, nil),
		"exclude_tags": withTags(nil, []string{"web"}),
		"ids.snaplen":  agentRawConfig(`{"ids": {"snaplen": 1500}}`),
		"telemetry":    agentRawConfig(`{"telemetry": {"enabled": true}}`),
	}
	for name, mutate := range restart {
		t.Run("restart "+name, func(t *testing.T) {
			got := render(mutate)
			if got.Hash == base.Hash || got.RestartHash == base.RestartHash {
				t.Errorf("hash changed %v, restart hash changed %v; want both", got.Hash != base.Hash, got.RestartHash != base.RestartHash)
			}
		})
	}
}

// Fields under firewall.ids and ids that are not hot must still move
// RestartHash, or the strip would eat more than the six fields.
func TestRenderAgentConfig_RestartHashStripsOnlyTheHotSet(t *testing.T) {
	a := canonicalConfigSansHotReloadIds("firewall:\n  ids:\n    enabled: true\n    max_flows: 1\n")
	b := canonicalConfigSansHotReloadIds("firewall:\n  ids:\n    enabled: false\n    max_flows: 2\n")
	if a == b {
		t.Error("firewall.ids.enabled is stripped; it is not hot")
	}
}

func TestAgentConfigDefaults_UseOnlyKnownKeys(t *testing.T) {
	var defaults map[string]any
	if err := yaml.Unmarshal(agentConfigDefaults, &defaults); err != nil {
		t.Fatal(err)
	}
	// Top-level sections of Synapse's Config that the defaults may set.
	known := map[string]map[string]bool{
		"mode":         nil,
		"multi_thread": nil,
		"daemon":       {"enabled": true, "working_directory": true},
		"network":      {"iface": true},
		"firewall":     {"mode": true},
		"ids":          {"enabled": true, "enforce_block": true, "rule_paths": true, "address_vars": true},
		"logging":      {"level": true, "file_logging_enabled": true},
		"platform":     {"threat": true, "geoip": true},
	}
	for key, value := range defaults {
		keys, ok := known[key]
		if !ok {
			t.Errorf("defaults set top-level key %q, which Synapse ignores or the agent does not use", key)
			continue
		}
		if keys == nil {
			continue
		}
		section, _ := value.(map[string]any)
		for sub := range section {
			if !keys[sub] {
				t.Errorf("defaults set %s.%s, which is not a known key", key, sub)
			}
		}
	}
	if net, _ := defaults["network"].(map[string]any); net != nil {
		if _, has := net["disable_xdp"]; has {
			t.Error("network.disable_xdp is ignored by Synapse")
		}
	}
	for _, banned := range []string{"geoip", "proxy", "pingora", "arxignis"} {
		if _, has := defaults[banned]; has {
			t.Errorf("defaults set %q", banned)
		}
	}
}

func TestRenderAgentConfig_HomeNetEntries(t *testing.T) {
	render := func(entries ...string) (AgentConfigOutput, error) {
		return RenderAgentConfig(AgentConfigInput{Agent: agentForConfig(func(s *synapsev1alpha1.SynapseAgentSpec) {
			s.IDS = &synapsev1alpha1.AgentIDSSpec{HomeNet: entries}
		})})
	}

	// A bare address is written as it is, not widened to /32 or /128.
	out, err := render("10.0.0.1", "10.0.0.0/8", "fd00::1", "fd00::/8")
	if err != nil {
		t.Fatalf("valid entries refused: %v", err)
	}
	if !strings.Contains(string(out.YAML), "HOME_NET: '[10.0.0.1,10.0.0.0/8,fd00::1,fd00::/8]'") {
		t.Errorf("HOME_NET not as written:\n%s", out.YAML)
	}

	for _, bad := range []string{"10.0.0.0/33", "a,b", "10.0.0.0/8,any", "[x]", "[10.0.0.0/8]", "!10.0.0.0/8", "", "any", " 10.0.0.0/8", "10.0.0.0/8 ", "fe80::1%eth0"} {
		t.Run(fmt.Sprintf("%q", bad), func(t *testing.T) {
			_, err := render("192.168.0.0/16", bad)
			if err == nil {
				t.Fatal("render accepted the entry")
			}
			if !strings.Contains(err.Error(), "spec.ids.homeNet[1]") {
				t.Errorf("err = %v, want it to name spec.ids.homeNet[1]", err)
			}
		})
	}
}

func TestRenderAgentConfig_RawIfaceWithCaptureInterfaces(t *testing.T) {
	withInterfaces := func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.Capture = &synapsev1alpha1.AgentCaptureSpec{Interfaces: []string{"eth0"}}
	}
	raw := agentRawConfig(`{"network": {"iface": "eth1"}}`)

	_, err := RenderAgentConfig(AgentConfigInput{Agent: agentForConfig(raw, withInterfaces)})
	if err == nil {
		t.Fatal("render accepted network.iface beside spec.capture.interfaces")
	}
	for _, want := range []string{"spec.config.network.iface", "spec.capture.interfaces"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("err = %v, want it to name %s", err, want)
		}
	}

	tree := agentTree(t, AgentConfigInput{Agent: agentForConfig(raw)})
	wantAt(t, tree, "network.iface", "eth1")
	wantAbsent(t, tree, "network.ifaces")
}

// With the IDS off nothing reloads the file in a running agent, so every
// change has to roll the pods.
func TestRenderAgentConfig_RestartHashWithIDSOff(t *testing.T) {
	off := func(homeNet ...string) func(*synapsev1alpha1.SynapseAgentSpec) {
		return func(s *synapsev1alpha1.SynapseAgentSpec) {
			s.IDS = &synapsev1alpha1.AgentIDSSpec{Enabled: boolPtr(false), HomeNet: homeNet}
		}
	}
	render := func(mutate ...func(*synapsev1alpha1.SynapseAgentSpec)) AgentConfigOutput {
		return renderAgentOK(t, AgentConfigInput{Agent: agentForConfig(mutate...)})
	}
	base := render(off())
	changed := render(off("10.0.0.0/8"))
	if changed.RestartHash == base.RestartHash {
		t.Error("a HOME_NET change with the IDS off did not move RestartHash")
	}
	if changed.RestartHash != changed.Hash {
		t.Error("with the IDS off RestartHash should equal Hash")
	}
	hot := render(off(), agentRawConfig(`{"ids": {"max_flows": 99}}`))
	if hot.RestartHash == base.RestartHash {
		t.Error("a hot field change with the IDS off did not move RestartHash")
	}

	on := render(func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.IDS = &synapsev1alpha1.AgentIDSSpec{Enabled: boolPtr(true), HomeNet: []string{"10.0.0.0/8"}}
	})
	onBase := render(func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.IDS = &synapsev1alpha1.AgentIDSSpec{Enabled: boolPtr(true)}
	})
	if on.RestartHash != onBase.RestartHash {
		t.Error("a HOME_NET change with the IDS on moved RestartHash")
	}
}

// The restart hash is computed from the tree, not by a float64 round trip.
func TestRenderAgentConfig_RestartHashKeepsBigIntegers(t *testing.T) {
	render := func(raw string) AgentConfigOutput {
		return renderAgentOK(t, AgentConfigInput{Agent: agentForConfig(agentRawConfig(raw))})
	}
	for name, pair := range map[string][2]string{
		"ids.poll_timeout_ms": {`{"ids": {"poll_timeout_ms": 9007199254740993}}`, `{"ids": {"poll_timeout_ms": 9007199254740992}}`},
		"u64 max":             {`{"telemetry": {"limit": 18446744073709551615}}`, `{"telemetry": {"limit": 18446744073709551614}}`},
	} {
		t.Run(name, func(t *testing.T) {
			if render(pair[0]).RestartHash == render(pair[1]).RestartHash {
				t.Error("two different integers give the same RestartHash")
			}
		})
	}
}

func TestAgentRestartHash_StripsOnlyTheHotSet(t *testing.T) {
	tree := func(ids, fwIDS map[string]any) map[string]any {
		return map[string]any{"ids": ids, "firewall": map[string]any{"ids": fwIDS}}
	}
	for _, f := range hotReloadIdsFields {
		one := agentRestartHash(tree(map[string]any{f: "1"}, map[string]any{f: "1"}))
		two := agentRestartHash(tree(map[string]any{f: "2"}, map[string]any{f: "2"}))
		if one != two {
			t.Errorf("%s counts as a restart field", f)
		}
	}
	a := agentRestartHash(tree(map[string]any{"enabled": true, "max_flows": 1}, map[string]any{"enabled": true}))
	b := agentRestartHash(tree(map[string]any{"enabled": false, "max_flows": 2}, map[string]any{"enabled": true}))
	if a == b {
		t.Error("ids.enabled is stripped; it is not hot")
	}
	c := agentRestartHash(tree(map[string]any{"max_flows": 1}, map[string]any{"enabled": true}))
	d := agentRestartHash(tree(map[string]any{"max_flows": 1}, map[string]any{"enabled": false}))
	if c == d {
		t.Error("firewall.ids.enabled is stripped; it is not hot")
	}
	in := map[string]any{"max_flows": 1, "x": 2}
	agentRestartHash(tree(in, nil))
	if _, ok := in["max_flows"]; !ok {
		t.Error("agentRestartHash edited its input")
	}
}

func TestRenderAgentConfig_RefusesControlCharacters(t *testing.T) {
	cases := map[string]struct {
		mutate func(*synapsev1alpha1.SynapseAgentSpec)
		path   string
	}{
		"identity.cluster": {func(s *synapsev1alpha1.SynapseAgentSpec) {
			s.Platform = &synapsev1alpha1.AgentPlatformSpec{Identity: &synapsev1alpha1.AgentIdentitySpec{Cluster: "prod\x01eu"}}
		}, "spec.platform.identity.cluster"},
		"capture.interfaces": {func(s *synapsev1alpha1.SynapseAgentSpec) {
			s.Capture = &synapsev1alpha1.AgentCaptureSpec{Interfaces: []string{"eth0", "eth\x011"}}
		}, "spec.capture.interfaces[1]"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := RenderAgentConfig(AgentConfigInput{Agent: agentForConfig(c.mutate)})
			if err == nil || !strings.Contains(err.Error(), c.path) {
				t.Errorf("err = %v, want it to name %s", err, c.path)
			}
		})
	}
}

func TestRenderAgentConfig_MergeErrors(t *testing.T) {
	t.Run("a null over a default object", func(t *testing.T) {
		_, err := RenderAgentConfig(AgentConfigInput{Agent: agentForConfig(agentRawConfig(`{"ids": null}`))})
		if err == nil || !strings.Contains(err.Error(), "spec.config.ids") {
			t.Errorf("err = %v, want it to name spec.config.ids", err)
		}
	})
	t.Run("a key with a control character", func(t *testing.T) {
		_, err := RenderAgentConfig(AgentConfigInput{Agent: agentForConfig(agentRawConfig(`{"telemetry": {"a\u0001": 1}}`))})
		if err == nil || !strings.Contains(err.Error(), "spec.config.telemetry") {
			t.Errorf("err = %v, want it to name spec.config.telemetry", err)
		}
	})
	t.Run("the order of several errors is stable", func(t *testing.T) {
		raw := `{"ids": {"a\u0001": 1}, "logging": {"b\u0001": 1}, "platform": {"c\u0001": 1}, "network": {"d\u0001": 1}, "telemetry": {"e\u0001": 1}}`
		in := AgentConfigInput{Agent: agentForConfig(agentRawConfig(raw))}
		_, first := RenderAgentConfig(in)
		if first == nil {
			t.Fatal("render accepted the keys")
		}
		for i := 0; i < 30; i++ {
			if _, err := RenderAgentConfig(in); err == nil || err.Error() != first.Error() {
				t.Fatalf("render %d: %v, want %v", i, err, first)
			}
		}
	})
}

func TestRenderAgentConfig_ClusterDefault(t *testing.T) {
	identity := func(enabled *bool, cluster string) func(*synapsev1alpha1.SynapseAgentSpec) {
		return func(s *synapsev1alpha1.SynapseAgentSpec) {
			s.Platform = &synapsev1alpha1.AgentPlatformSpec{Identity: &synapsev1alpha1.AgentIdentitySpec{Enabled: enabled, Cluster: cluster}}
		}
	}
	cases := []struct {
		name     string
		agent    *synapsev1alpha1.SynapseAgent
		operator string
		want     any
	}{
		{"enabled and spec empty takes the operator's", agentForConfig(identity(boolPtr(true), "")), "prod-eu", "prod-eu"},
		{"spec wins", agentForConfig(identity(boolPtr(true), "mine")), "prod-eu", "mine"},
		{"spec renders without the operator's", agentForConfig(identity(boolPtr(true), "mine")), "", "mine"},
		{"identity off gets nothing", agentForConfig(identity(boolPtr(false), "")), "prod-eu", nil},
		{"identity unset gets nothing", agentForConfig(identity(nil, "")), "prod-eu", nil},
		{"no platform gets nothing", agentForConfig(), "prod-eu", nil},
		{"enabled with no operator id gets nothing", agentForConfig(identity(boolPtr(true), "")), "", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tree := agentTree(t, AgentConfigInput{Agent: tc.agent, ClusterID: tc.operator})
			platform, _ := tree["platform"].(map[string]any)
			ident, _ := platform["identity"].(map[string]any)
			if got := ident["cluster"]; got != tc.want {
				t.Errorf("platform.identity.cluster = %v, want %v", got, tc.want)
			}
		})
	}

	// The input that is not typed-enabled must not change the output at all.
	a := agentForConfig(identity(nil, ""))
	if string(renderAgentOK(t, AgentConfigInput{Agent: a}).YAML) != string(renderAgentOK(t, AgentConfigInput{Agent: a, ClusterID: "prod-eu"}).YAML) {
		t.Error("the operator's id changed the config of an agent without identity enabled")
	}
}

func wantList(t *testing.T, tree map[string]any, path string, want []any) {
	t.Helper()
	got, ok := at(tree, path)
	if !ok || !reflect.DeepEqual(got, want) {
		t.Errorf("%s = %v (present %v), want %v", path, got, ok, want)
	}
}

func TestRenderAgentConfig_Tags(t *testing.T) {
	tree := func(mutate ...func(*synapsev1alpha1.SynapseAgentSpec)) map[string]any {
		return agentTree(t, AgentConfigInput{Agent: agentForConfig(mutate...)})
	}

	t.Run("unset renders neither key", func(t *testing.T) {
		tr := tree()
		wantAbsent(t, tr, "tags")
		wantAbsent(t, tr, "exclude_tags")
	})
	t.Run("empty lists render neither key", func(t *testing.T) {
		tr := tree(withTags([]string{}, []string{}))
		wantAbsent(t, tr, "tags")
		wantAbsent(t, tr, "exclude_tags")
	})
	t.Run("tags alone", func(t *testing.T) {
		tr := tree(withTags([]string{"web-*", "db"}, nil))
		wantList(t, tr, "tags", []any{"web-*", "db"})
		wantAbsent(t, tr, "exclude_tags")
	})
	t.Run("exclude tags alone", func(t *testing.T) {
		tr := tree(withTags(nil, []string{"canary"}))
		wantAbsent(t, tr, "tags")
		wantList(t, tr, "exclude_tags", []any{"canary"})
	})
	t.Run("a raw key is refused", func(t *testing.T) {
		_, err := RenderAgentConfig(AgentConfigInput{Agent: agentForConfig(withTags([]string{"a"}, nil), agentRawConfig(`{"tags": ["b"]}`))})
		if err == nil || !strings.Contains(err.Error(), "spec.config.tags") {
			t.Errorf("err = %v, want it to name spec.config.tags", err)
		}
	})
}

func TestRenderAgentConfig_PolicyEdges(t *testing.T) {
	typed := func(enabled *bool) func(*synapsev1alpha1.SynapseAgentSpec) {
		return func(s *synapsev1alpha1.SynapseAgentSpec) {
			if s.Platform == nil {
				s.Platform = &synapsev1alpha1.AgentPlatformSpec{}
			}
			s.Platform.PolicyEdges = &synapsev1alpha1.AgentPolicyEdgesSpec{Enabled: enabled}
		}
	}
	edges := func(t *testing.T, a *synapsev1alpha1.SynapseAgent) (map[string]any, bool) {
		t.Helper()
		platform, _ := agentTree(t, AgentConfigInput{Agent: a})["platform"].(map[string]any)
		block, present := platform["policy_edges"].(map[string]any)
		return block, present
	}

	t.Run("typed on renders enabled true", func(t *testing.T) {
		block, present := edges(t, agentForConfig(typed(boolPtr(true))))
		if !present || block["enabled"] != true {
			t.Errorf("platform.policy_edges = %v, want enabled: true", block)
		}
	})
	for name, a := range map[string]*synapsev1alpha1.SynapseAgent{
		"typed empty renders nothing": agentForConfig(typed(nil)),
		"no platform renders nothing": agentForConfig(),
	} {
		t.Run(name, func(t *testing.T) {
			if block, present := edges(t, a); present {
				t.Errorf("platform.policy_edges = %v, want no block", block)
			}
		})
	}

	t.Run("typed off renders an explicit false", func(t *testing.T) {
		block, present := edges(t, agentForConfig(typed(boolPtr(false))))
		if !present || block["enabled"] != false {
			t.Errorf("platform.policy_edges = %v, want enabled: false", block)
		}
	})
	t.Run("typed off with a raw url renders false and keeps the url", func(t *testing.T) {
		a := agentForConfig(typed(boolPtr(false)), agentRawConfig(`{"platform": {"policy_edges": {"url": "https://example.test/v1"}}}`))
		block, present := edges(t, a)
		if !present || block["enabled"] != false || block["url"] != "https://example.test/v1" {
			t.Errorf("platform.policy_edges = %v, want enabled: false and the url", block)
		}
	})

	t.Run("a raw block alone passes through", func(t *testing.T) {
		block, present := edges(t, agentForConfig(agentRawConfig(`{"platform": {"policy_edges": {"enabled": true, "url": "https://example.test/v1"}}}`)))
		if !present || block["enabled"] != true || block["url"] != "https://example.test/v1" {
			t.Errorf("platform.policy_edges = %v, want the raw block kept", block)
		}
	})

	for name, typedEnabled := range map[string]*bool{"on": boolPtr(true), "off": boolPtr(false)} {
		t.Run("a raw enabled beside typed "+name+" is refused", func(t *testing.T) {
			a := agentForConfig(typed(typedEnabled), agentRawConfig(`{"platform": {"policy_edges": {"enabled": false}}}`))
			_, err := RenderAgentConfig(AgentConfigInput{Agent: a})
			if err == nil {
				t.Fatal("render accepted both")
			}
			for _, want := range []string{"spec.config.platform.policy_edges.enabled", "spec.platform.policyEdges.enabled"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error does not mention %q: %v", want, err)
				}
			}
		})
	}

	t.Run("other raw policy_edges keys beside typed are allowed", func(t *testing.T) {
		a := agentForConfig(typed(boolPtr(true)), agentRawConfig(`{"platform": {"policy_edges": {"url": "https://example.test/v1"}}}`))
		block, _ := edges(t, a)
		if block["enabled"] != true || block["url"] != "https://example.test/v1" {
			t.Errorf("platform.policy_edges = %v, want enabled and url", block)
		}
	})
}

func TestRenderAgentConfig_EastWestDownloadDefaults(t *testing.T) {
	identityOn := func(on bool) func(*synapsev1alpha1.SynapseAgentSpec) {
		return func(s *synapsev1alpha1.SynapseAgentSpec) {
			if s.Platform == nil {
				s.Platform = &synapsev1alpha1.AgentPlatformSpec{}
			}
			s.Platform.Identity = &synapsev1alpha1.AgentIdentitySpec{Enabled: boolPtr(on)}
		}
	}
	edgesOn := func(on bool) func(*synapsev1alpha1.SynapseAgentSpec) {
		return func(s *synapsev1alpha1.SynapseAgentSpec) {
			if s.Platform == nil {
				s.Platform = &synapsev1alpha1.AgentPlatformSpec{}
			}
			s.Platform.PolicyEdges = &synapsev1alpha1.AgentPolicyEdgesSpec{Enabled: boolPtr(on)}
		}
	}
	// block returns platform.<name> and whether it is there.
	block := func(t *testing.T, a *synapsev1alpha1.SynapseAgent, name string) (map[string]any, bool) {
		t.Helper()
		platform, _ := agentTree(t, AgentConfigInput{Agent: a})["platform"].(map[string]any)
		b, present := platform[name].(map[string]any)
		return b, present
	}
	const apiURL = "https://api.gen0sec.com/v1"

	t.Run("identity on defaults url and path", func(t *testing.T) {
		b, _ := block(t, agentForConfig(identityOn(true)), "identity")
		if b["url"] != apiURL || b["path"] != "/var/lib/synapse/identity.mmdb" {
			t.Errorf("platform.identity = %v", b)
		}
	})
	t.Run("policyEdges on defaults url and path", func(t *testing.T) {
		b, _ := block(t, agentForConfig(edgesOn(true)), "policy_edges")
		if b["url"] != apiURL || b["path"] != "/var/lib/synapse/policy-edges.txt" {
			t.Errorf("platform.policy_edges = %v", b)
		}
	})
	t.Run("identity on leaves policy_edges alone", func(t *testing.T) {
		if b, present := block(t, agentForConfig(identityOn(true)), "policy_edges"); present {
			t.Errorf("platform.policy_edges = %v, want none", b)
		}
	})
	t.Run("identity off fills nothing", func(t *testing.T) {
		b, _ := block(t, agentForConfig(identityOn(false)), "identity")
		if _, ok := b["url"]; ok {
			t.Errorf("platform.identity = %v, want no url", b)
		}
		if _, ok := b["path"]; ok {
			t.Errorf("platform.identity = %v, want no path", b)
		}
	})
	t.Run("policyEdges off fills nothing", func(t *testing.T) {
		b, _ := block(t, agentForConfig(edgesOn(false)), "policy_edges")
		if _, ok := b["url"]; ok {
			t.Errorf("platform.policy_edges = %v, want no url", b)
		}
		if _, ok := b["path"]; ok {
			t.Errorf("platform.policy_edges = %v, want no path", b)
		}
	})
	t.Run("a raw block alone fills nothing", func(t *testing.T) {
		b, _ := block(t, agentForConfig(agentRawConfig(`{"platform": {"identity": {"refresh_secs": 60}}}`)), "identity")
		if _, ok := b["url"]; ok {
			t.Errorf("platform.identity = %v, want no url", b)
		}
	})
	t.Run("raw url and path are kept", func(t *testing.T) {
		a := agentForConfig(identityOn(true), agentRawConfig(`{"platform": {"identity": {"url": "https://example.test/v1", "path": "/data/id.mmdb"}}}`))
		b, _ := block(t, a, "identity")
		if b["url"] != "https://example.test/v1" || b["path"] != "/data/id.mmdb" {
			t.Errorf("platform.identity = %v", b)
		}
	})
	t.Run("an empty url is unset and not defaulted", func(t *testing.T) {
		a := agentForConfig(identityOn(true), agentRawConfig(`{"platform": {"identity": {"url": ""}}}`))
		b, _ := block(t, a, "identity")
		if url, ok := b["url"]; ok {
			t.Errorf("platform.identity.url = %v, want the key absent", url)
		}
		if b["path"] != "/var/lib/synapse/identity.mmdb" {
			t.Errorf("platform.identity.path = %v, want the default", b["path"])
		}
	})
	t.Run("an empty path is unset and not defaulted", func(t *testing.T) {
		a := agentForConfig(identityOn(true), agentRawConfig(`{"platform": {"identity": {"path": ""}}}`))
		b, _ := block(t, a, "identity")
		if path, ok := b["path"]; ok {
			t.Errorf("platform.identity.path = %v, want the key absent", path)
		}
		if b["url"] != apiURL {
			t.Errorf("platform.identity.url = %v, want the default", b["url"])
		}
	})
	t.Run("policyEdges: an empty url is unset and not defaulted", func(t *testing.T) {
		a := agentForConfig(edgesOn(true), agentRawConfig(`{"platform": {"policy_edges": {"url": ""}}}`))
		b, _ := block(t, a, "policy_edges")
		if url, ok := b["url"]; ok {
			t.Errorf("platform.policy_edges.url = %v, want the key absent", url)
		}
		if b["path"] != "/var/lib/synapse/policy-edges.txt" {
			t.Errorf("platform.policy_edges.path = %v, want the default", b["path"])
		}
	})
	t.Run("policyEdges: an empty path is unset and not defaulted", func(t *testing.T) {
		a := agentForConfig(edgesOn(true), agentRawConfig(`{"platform": {"policy_edges": {"path": ""}}}`))
		b, _ := block(t, a, "policy_edges")
		if path, ok := b["path"]; ok {
			t.Errorf("platform.policy_edges.path = %v, want the key absent", path)
		}
		if b["url"] != apiURL {
			t.Errorf("platform.policy_edges.url = %v, want the default", b["url"])
		}
	})
	t.Run("a null url gets the default", func(t *testing.T) {
		a := agentForConfig(edgesOn(true), agentRawConfig(`{"platform": {"policy_edges": {"url": null}}}`))
		b, _ := block(t, a, "policy_edges")
		if b["url"] != apiURL {
			t.Errorf("platform.policy_edges.url = %v, want the default", b["url"])
		}
	})
}

func withCapture(c synapsev1alpha1.AgentCaptureSpec) func(*synapsev1alpha1.SynapseAgentSpec) {
	return func(s *synapsev1alpha1.SynapseAgentSpec) { s.Capture = &c }
}

func TestRenderAgentConfig_ObserverConflicts(t *testing.T) {
	keys := []string{"observe_interfaces", "observe_egress_interfaces", "observe_mode", "observe_pod_veths"}
	rawWith := func(key string) func(*synapsev1alpha1.SynapseAgentSpec) {
		return agentRawConfig(`{"capture": {"` + key + `": "raw"}}`)
	}
	typed := map[string]synapsev1alpha1.AgentCaptureSpec{
		"observe_interfaces":        {ObserveInterfaces: []string{"eth0"}},
		"observe_egress_interfaces": {ObserveEgressInterfaces: []string{"auto"}},
		"observe_mode":              {ObserveMode: "tcx"},
		"observe_pod_veths":         {ObservePodVeths: boolPtr(true)},
	}
	presetWrites := map[string]map[string]bool{
		"cilium": {"observe_interfaces": true, "observe_egress_interfaces": true, "observe_mode": true},
		"bridge": {"observe_interfaces": true, "observe_egress_interfaces": true, "observe_mode": true, "observe_pod_veths": true},
		"none":   {},
		"":       {},
	}
	typedField := map[string]string{
		"observe_interfaces":        "observeInterfaces",
		"observe_egress_interfaces": "observeEgressInterfaces",
		"observe_mode":              "observeMode",
		"observe_pod_veths":         "observePodVeths",
	}
	refused := func(t *testing.T, key string, capture synapsev1alpha1.AgentCaptureSpec, hint string, notWant string) {
		t.Helper()
		_, err := RenderAgentConfig(AgentConfigInput{Agent: agentForConfig(rawWith(key), withCapture(capture))})
		if err == nil {
			t.Fatalf("render accepted capture.%s beside %s", key, hint)
		}
		for _, want := range []string{"spec.config.capture." + key, hint} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("err = %v, want it to name %s", err, want)
			}
		}
		if notWant != "" && strings.Contains(err.Error(), notWant) {
			t.Errorf("err = %v, want it not to name %s", err, notWant)
		}
	}

	for _, key := range keys {
		t.Run("typed "+key, func(t *testing.T) {
			refused(t, key, typed[key], "use spec.capture."+typedField[key]+", or remove it from spec.capture", "spec.capture.cni")
		})
		for cni, writes := range presetWrites {
			t.Run("preset "+cni+" "+key, func(t *testing.T) {
				capture := synapsev1alpha1.AgentCaptureSpec{CNI: cni}
				if writes[key] {
					refused(t, key, capture, "spec.capture.cni "+cni+" sets it; use spec.capture."+typedField[key]+" to change it", "")
					return
				}
				tree := agentTree(t, AgentConfigInput{Agent: agentForConfig(rawWith(key), withCapture(capture))})
				if _, ok := tree["capture"].(map[string]any)[key]; !ok {
					t.Errorf("capture.%s did not pass through", key)
				}
			})
		}
		t.Run("raw alone "+key, func(t *testing.T) {
			agentTree(t, AgentConfigInput{Agent: agentForConfig(rawWith(key))})
		})
	}

	t.Run("a raw key beside an unrelated capture field", func(t *testing.T) {
		agentTree(t, AgentConfigInput{Agent: agentForConfig(rawWith("observe_mode"), withCapture(synapsev1alpha1.AgentCaptureSpec{Interfaces: []string{"eth0"}}))})
	})

	t.Run("passthrough keeps the raw value", func(t *testing.T) {
		tree := agentTree(t, AgentConfigInput{Agent: agentForConfig(agentRawConfig(`{"capture": {"observe_mode": "af_packet"}}`))})
		wantAt(t, tree, "capture.observe_mode", "af_packet")
	})

	t.Run("control characters are refused", func(t *testing.T) {
		_, err := RenderAgentConfig(AgentConfigInput{Agent: agentForConfig(withCapture(synapsev1alpha1.AgentCaptureSpec{
			ObserveInterfaces: []string{"eth0", "a\x01b"}, ObserveEgressInterfaces: []string{"c\x01d"},
		}))})
		if err == nil {
			t.Fatal("render accepted control characters")
		}
		for _, want := range []string{"spec.capture.observeInterfaces[1]", "spec.capture.observeEgressInterfaces[0]"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("err = %v, want it to name %s", err, want)
			}
		}
	})
}

func TestRenderAgentConfig_Detections(t *testing.T) {
	const key = "east_west.detections.enabled"
	t.Run("unset renders nothing", func(t *testing.T) {
		wantAbsent(t, agentTree(t, AgentConfigInput{Agent: agentForConfig()}), "east_west")
		tree := agentTree(t, AgentConfigInput{Agent: agentForConfig(func(s *synapsev1alpha1.SynapseAgentSpec) {
			s.EastWest = &synapsev1alpha1.AgentEastWestSpec{Detections: &synapsev1alpha1.AgentDetectionsSpec{}}
		})})
		wantAbsent(t, tree, "east_west")
	})
	t.Run("true and false each render", func(t *testing.T) {
		for _, v := range []bool{true, false} {
			wantAt(t, agentTree(t, AgentConfigInput{Agent: agentForConfig(withDetections(v))}), key, v)
		}
	})
	t.Run("it renders beside the baseline", func(t *testing.T) {
		tree := agentTree(t, AgentConfigInput{Agent: agentForConfig(withBaseline(synapsev1alpha1.EdgeBaselineSpec{Enabled: true}), withDetections(false))})
		wantAt(t, tree, key, false)
		wantAt(t, tree, "east_west.baseline.enabled", true)
	})
	t.Run("a raw key passes through while the field is unset", func(t *testing.T) {
		tree := agentTree(t, AgentConfigInput{Agent: agentForConfig(agentRawConfig(`{"east_west": {"detections": {"enabled": false}}}`))})
		wantAt(t, tree, key, false)
	})
	t.Run("a raw key beside the field is refused, whatever the field says", func(t *testing.T) {
		for _, v := range []bool{true, false} {
			_, err := RenderAgentConfig(AgentConfigInput{Agent: agentForConfig(
				withDetections(v), agentRawConfig(`{"east_west": {"detections": {"enabled": true}}}`))})
			if err == nil {
				t.Fatalf("enabled=%v: the raw key was accepted", v)
			}
			if !strings.Contains(err.Error(), "spec.config.east_west.detections.enabled") || !strings.Contains(err.Error(), "spec.eastWest.detections") {
				t.Errorf("err = %v, want it to name the key and spec.eastWest.detections", err)
			}
		}
	})
	t.Run("a raw rules block passes through beside the field", func(t *testing.T) {
		tree := agentTree(t, AgentConfigInput{Agent: agentForConfig(
			withDetections(true), agentRawConfig(`{"east_west": {"detections": {"rules": {"lm-new-ssh": {"enabled": false}}}}}`))})
		wantAt(t, tree, key, true)
		wantAt(t, tree, "east_west.detections.rules.lm-new-ssh.enabled", false)
	})
	// Synapse applies east_west.detections.enabled on a config reload
	// without a restart, so it is in the hot set.
	t.Run("it is hot: Hash moves and RestartHash does not", func(t *testing.T) {
		base := renderAgentOK(t, AgentConfigInput{Agent: agentForConfig()})
		on := renderAgentOK(t, AgentConfigInput{Agent: agentForConfig(withDetections(true))})
		off := renderAgentOK(t, AgentConfigInput{Agent: agentForConfig(withDetections(false))})
		if on.Hash == base.Hash || on.Hash == off.Hash {
			t.Error("Hash did not change")
		}
		if on.RestartHash != base.RestartHash || off.RestartHash != base.RestartHash {
			t.Error("RestartHash changed on a hot-reloadable field")
		}
		other := renderAgentOK(t, AgentConfigInput{Agent: agentForConfig(withDetections(true), agentRawConfig(`{"east_west": {"detections": {"rules": {"lm-new-ssh": {"enabled": false}}}}}`))})
		if other.RestartHash == on.RestartHash {
			t.Error("a rules change did not move RestartHash")
		}
	})
}
