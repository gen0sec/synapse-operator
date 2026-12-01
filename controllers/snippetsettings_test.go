package controllers

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)


// snippetFieldCases is every typed setting of spec.snippet, set alone: the
// key it renders and the value that key reads back as. set applies it to the
// settings, the phase of a proxy's access side and the phase of its flow side.
var snippetFieldCases = []struct {
	name string
	key  string
	want any
	set  func(*synapsev1alpha1.SnippetSettings, *synapsev1alpha1.SnippetPhase, *synapsev1alpha1.SnippetPhase)
	raw  string // a raw spec.config that sets the same key
}{
	{"required", "snippet.required", true,
		func(s *synapsev1alpha1.SnippetSettings, _, _ *synapsev1alpha1.SnippetPhase) { s.Required = ptr(true) },
		`{"snippet": {"required": false}}`},
	{"hotReload", "snippet.hot_reload", true,
		func(s *synapsev1alpha1.SnippetSettings, _, _ *synapsev1alpha1.SnippetPhase) { s.HotReload = ptr(true) },
		`{"snippet": {"hot_reload": false}}`},
	{"reloadDebounceMs", "snippet.reload_debounce_ms", float64(250),
		func(s *synapsev1alpha1.SnippetSettings, _, _ *synapsev1alpha1.SnippetPhase) { s.ReloadDebounceMs = ptr(int64(250)) },
		`{"snippet": {"reload_debounce_ms": 1}}`},
	{"memoryLimitMB", "snippet.memory_limit_mb", float64(64),
		func(s *synapsev1alpha1.SnippetSettings, _, _ *synapsev1alpha1.SnippetPhase) { s.MemoryLimitMB = ptr(int64(64)) },
		`{"snippet": {"memory_limit_mb": 1}}`},
	{"deadlineMs", "snippet.deadline_ms", float64(20),
		func(s *synapsev1alpha1.SnippetSettings, _, _ *synapsev1alpha1.SnippetPhase) { s.DeadlineMs = ptr(int64(20)) },
		`{"snippet": {"deadline_ms": 1}}`},
	{"breakerThreshold", "snippet.breaker_threshold", float64(3),
		func(s *synapsev1alpha1.SnippetSettings, _, _ *synapsev1alpha1.SnippetPhase) { s.BreakerThreshold = ptr(int32(3)) },
		`{"snippet": {"breaker_threshold": 1}}`},
	{"sharedDicts", "snippet.shared_dicts", []any{
		map[string]any{"name": "watchlist", "entries": float64(10000)},
		map[string]any{"name": "seen", "entries": float64(50)},
	},
		func(s *synapsev1alpha1.SnippetSettings, _, _ *synapsev1alpha1.SnippetPhase) {
			s.SharedDicts = []synapsev1alpha1.SharedDict{{Name: "watchlist", Entries: 10000}, {Name: "seen", Entries: 50}}
		},
		`{"snippet": {"shared_dicts": []}}`},
	{"flow instructionLimit", "snippet.flow_by_axon.instruction_limit", float64(500000),
		func(_ *synapsev1alpha1.SnippetSettings, _, f *synapsev1alpha1.SnippetPhase) { f.InstructionLimit = ptr(int64(500000)) },
		`{"snippet": {"flow_by_axon": {"instruction_limit": 1}}}`},
	{"flow deadlineMs", "snippet.flow_by_axon.deadline_ms", float64(80),
		func(_ *synapsev1alpha1.SnippetSettings, _, f *synapsev1alpha1.SnippetPhase) { f.DeadlineMs = ptr(int64(80)) },
		`{"snippet": {"flow_by_axon": {"deadline_ms": 1}}}`},
	{"flow allowBlock", "snippet.flow_by_axon.allow_block", true,
		func(_ *synapsev1alpha1.SnippetSettings, _, f *synapsev1alpha1.SnippetPhase) { f.AllowBlock = ptr(true) },
		`{"snippet": {"flow_by_axon": {"allow_block": false}}}`},
	{"flow filters", "snippet.flow_by_axon.filters", map[string]any{"scanner": "ids.score ge 50"},
		func(_ *synapsev1alpha1.SnippetSettings, _, f *synapsev1alpha1.SnippetPhase) {
			f.Filters = map[string]synapsev1alpha1.FilterExpression{"scanner": "ids.score ge 50"}
		},
		`{"snippet": {"flow_by_axon": {"filters": {"x": "tcp.dst_port eq 1"}}}}`},
}

// proxyOnlyCases are the access-phase settings, which an agent has no phase for.
var proxyOnlyCases = []struct {
	name string
	key  string
	want any
	set  func(*synapsev1alpha1.SnippetPhase)
	raw  string
}{
	{"access instructionLimit", "snippet.access_by_axon.instruction_limit", float64(200000),
		func(a *synapsev1alpha1.SnippetPhase) { a.InstructionLimit = ptr(int64(200000)) },
		`{"snippet": {"access_by_axon": {"instruction_limit": 1}}}`},
	{"access deadlineMs", "snippet.access_by_axon.deadline_ms", float64(7),
		func(a *synapsev1alpha1.SnippetPhase) { a.DeadlineMs = ptr(int64(7)) },
		`{"snippet": {"access_by_axon": {"deadline_ms": 1}}}`},
	{"access allowBlock", "snippet.access_by_axon.allow_block", true,
		func(a *synapsev1alpha1.SnippetPhase) { a.AllowBlock = ptr(true) },
		`{"snippet": {"access_by_axon": {"allow_block": false}}}`},
}

func agentWithSnippetFields(set func(*synapsev1alpha1.SnippetSettings, *synapsev1alpha1.SnippetPhase, *synapsev1alpha1.SnippetPhase)) func(*synapsev1alpha1.SynapseAgentSpec) {
	return func(s *synapsev1alpha1.SynapseAgentSpec) {
		withSnippet("snips", "a.lua")(s)
		if set != nil {
			set(&s.Snippet.SnippetSettings, nil, &s.Snippet.FlowByAxon)
		}
	}
}

func proxyWithSnippetFields(set func(*synapsev1alpha1.SnippetSettings, *synapsev1alpha1.SnippetPhase, *synapsev1alpha1.SnippetPhase), access func(*synapsev1alpha1.SnippetPhase)) func(*synapsev1alpha1.SynapseProxySpec) {
	return func(s *synapsev1alpha1.SynapseProxySpec) {
		bothPhases()(s)
		if set != nil {
			set(&s.Snippet.SnippetSettings, s.Snippet.AccessByAxon, s.Snippet.FlowByAxon)
		}
		if access != nil {
			access(s.Snippet.AccessByAxon)
		}
	}
}

func snippetKeyDeepEqual(t *testing.T, tree map[string]any, key string, want any) {
	t.Helper()
	got, ok := at(tree, key)
	if !ok {
		t.Errorf("%s: absent, want %v", key, want)
		return
	}
	if !jsonEqual(got, want) {
		t.Errorf("%s = %v (%T), want %v (%T)", key, got, got, want, want)
	}
}

func jsonEqual(a, b any) bool {
	switch av := a.(type) {
	case map[string]any:
		bv, ok := b.(map[string]any)
		if !ok || len(av) != len(bv) {
			return false
		}
		for k, v := range av {
			if !jsonEqual(v, bv[k]) {
				return false
			}
		}
		return true
	case []any:
		bv, ok := b.([]any)
		if !ok || len(av) != len(bv) {
			return false
		}
		for i := range av {
			if !jsonEqual(av[i], bv[i]) {
				return false
			}
		}
		return true
	}
	return a == b
}

func TestRenderAgentConfig_SnippetSettings(t *testing.T) {
	files := []string{"axon.flow.0.a.0123456789ab.lua"}
	in := func(mutate func(*synapsev1alpha1.SynapseAgentSpec), raw ...func(*synapsev1alpha1.SynapseAgentSpec)) AgentConfigInput {
		a := agentForConfig(mutate)
		for _, r := range raw {
			r(&a.Spec)
		}
		return AgentConfigInput{Agent: a, SnippetFiles: files}
	}

	t.Run("unset fields render no key", func(t *testing.T) {
		tr := agentTree(t, in(agentWithSnippetFields(nil)))
		for _, c := range snippetFieldCases {
			wantAbsent(t, tr, c.key)
		}
	})
	for _, c := range snippetFieldCases {
		t.Run(c.name+" renders alone", func(t *testing.T) {
			tr := agentTree(t, in(agentWithSnippetFields(c.set)))
			snippetKeyDeepEqual(t, tr, c.key, c.want)
			for _, other := range snippetFieldCases {
				if other.key != c.key {
					wantAbsent(t, tr, other.key)
				}
			}
		})
		t.Run(c.name+" refuses the raw key", func(t *testing.T) {
			_, err := RenderAgentConfig(in(agentWithSnippetFields(c.set), agentRawConfig(c.raw)))
			if err == nil || !strings.Contains(err.Error(), "spec.config."+c.key) || !strings.Contains(err.Error(), "spec.snippet") {
				t.Errorf("err = %v, want it to refuse spec.config.%s and point to spec.snippet", err, c.key)
			}
		})
	}
	t.Run("a raw key of an unset typed field passes through", func(t *testing.T) {
		raw := `{"snippet": {"required": true, "memory_limit_mb": 8, "flow_by_axon": {"allow_block": true}}}`
		tr := agentTree(t, in(agentWithSnippetFields(func(s *synapsev1alpha1.SnippetSettings, _, _ *synapsev1alpha1.SnippetPhase) {
			s.DeadlineMs = ptr(int64(20))
		}), agentRawConfig(raw)))
		wantAt(t, tr, "snippet.required", true)
		wantAt(t, tr, "snippet.memory_limit_mb", float64(8))
		wantAt(t, tr, "snippet.flow_by_axon.allow_block", true)
		wantAt(t, tr, "snippet.deadline_ms", float64(20))
	})
	t.Run("a setting changes the restart hash", func(t *testing.T) {
		base := renderAgentOK(t, in(agentWithSnippetFields(nil)))
		set := renderAgentOK(t, in(agentWithSnippetFields(func(s *synapsev1alpha1.SnippetSettings, _, _ *synapsev1alpha1.SnippetPhase) {
			s.Required = ptr(true)
		})))
		if base.RestartHash == set.RestartHash {
			t.Error("snippet.required did not change the restart hash")
		}
	})
	t.Run("golden", func(t *testing.T) {
		out := renderAgentOK(t, in(agentWithSnippetFields(fullSettings)))
		rulesGolden(t, "snippet-full", out.YAML)
	})
}

func fullSettings(s *synapsev1alpha1.SnippetSettings, _, f *synapsev1alpha1.SnippetPhase) {
	s.Required = ptr(true)
	s.HotReload = ptr(false)
	s.ReloadDebounceMs = ptr(int64(250))
	s.MemoryLimitMB = ptr(int64(64))
	s.DeadlineMs = ptr(int64(20))
	s.BreakerThreshold = ptr(int32(3))
	s.SharedDicts = []synapsev1alpha1.SharedDict{{Name: "watchlist", Entries: 10000}, {Name: "seen", Entries: 50}}
	f.InstructionLimit = ptr(int64(500000))
	f.DeadlineMs = ptr(int64(80))
	f.AllowBlock = ptr(true)
	f.Filters = map[string]synapsev1alpha1.FilterExpression{"scanner": "ids.score ge 50", "risky": "tcp.dst_port eq 443"}
}

func TestRenderProxyConfig_SnippetSettings(t *testing.T) {
	in := func(mutate func(*synapsev1alpha1.SynapseProxySpec), raw ...func(*synapsev1alpha1.SynapseProxySpec)) ProxyConfigInput {
		return ProxyConfigInput{Proxy: proxyForConfig(append([]func(*synapsev1alpha1.SynapseProxySpec){mutate}, raw...)...),
			AccessSnippetFiles: accessFiles, FlowSnippetFiles: flowFiles}
	}
	t.Run("unset fields render no key", func(t *testing.T) {
		tr := renderedTree(t, in(proxyWithSnippetFields(nil, nil)))
		for _, c := range snippetFieldCases {
			wantAbsent(t, tr, c.key)
		}
		for _, c := range proxyOnlyCases {
			wantAbsent(t, tr, c.key)
		}
	})
	for _, c := range snippetFieldCases {
		t.Run(c.name+" renders alone", func(t *testing.T) {
			tr := renderedTree(t, in(proxyWithSnippetFields(c.set, nil)))
			snippetKeyDeepEqual(t, tr, c.key, c.want)
			for _, other := range snippetFieldCases {
				if other.key != c.key {
					wantAbsent(t, tr, other.key)
				}
			}
		})
		t.Run(c.name+" refuses the raw key", func(t *testing.T) {
			_, errs := RenderProxyConfig(in(proxyWithSnippetFields(c.set, nil), rawConfig(c.raw)))
			err := errs.ToAggregate()
			if err == nil || !strings.Contains(err.Error(), "spec.config."+c.key) || !strings.Contains(err.Error(), "spec.snippet") {
				t.Errorf("err = %v, want it to refuse spec.config.%s and point to spec.snippet", err, c.key)
			}
		})
	}
	for _, c := range proxyOnlyCases {
		t.Run(c.name+" renders alone", func(t *testing.T) {
			tr := renderedTree(t, in(proxyWithSnippetFields(nil, c.set)))
			snippetKeyDeepEqual(t, tr, c.key, c.want)
			for _, other := range proxyOnlyCases {
				if other.key != c.key {
					wantAbsent(t, tr, other.key)
				}
			}
		})
		t.Run(c.name+" refuses the raw key", func(t *testing.T) {
			_, errs := RenderProxyConfig(in(proxyWithSnippetFields(nil, c.set), rawConfig(c.raw)))
			err := errs.ToAggregate()
			if err == nil || !strings.Contains(err.Error(), "spec.config."+c.key) || !strings.Contains(err.Error(), "spec.snippet") {
				t.Errorf("err = %v, want it to refuse spec.config.%s and point to spec.snippet", err, c.key)
			}
		})
	}
	t.Run("the settings of a phase that is not set are the user's", func(t *testing.T) {
		raw := `{"snippet": {"access_by_axon": {"allow_block": true, "instruction_limit": 9}}}`
		tr := renderedTree(t, ProxyConfigInput{
			Proxy:            proxyForConfig(withProxySnippet("", "flow-snips", nil, []string{"f.lua"}), rawConfig(raw)),
			FlowSnippetFiles: flowFiles,
		})
		wantAt(t, tr, "snippet.access_by_axon.allow_block", true)
		wantAt(t, tr, "snippet.access_by_axon.instruction_limit", float64(9))
	})
	t.Run("golden", func(t *testing.T) {
		out := renderOK(t, in(proxyWithSnippetFields(fullSettings, func(a *synapsev1alpha1.SnippetPhase) {
			a.InstructionLimit = ptr(int64(200000))
			a.DeadlineMs = ptr(int64(7))
			a.AllowBlock = ptr(false)
		})))
		path := filepath.Join("testdata", "proxyconfig", "snippet-full.yaml")
		if *updateGolden {
			if err := os.WriteFile(path, out.YAML, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		want, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("%v (run with -update-golden to create it)", err)
		}
		if string(out.YAML) != string(want) {
			t.Errorf("output differs from %s (run with -update-golden if the change is intended)\n--- got ---\n%s--- want ---\n%s", path, out.YAML, want)
		}
	})
}
