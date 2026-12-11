package controllers

import synapsev1alpha1 "synapse-operator/api/v1alpha1"

// snippetSetting is one Synapse config key the typed snippet fields set.
type snippetSetting struct {
	path  string
	value any
}

// snippetSettings lists the keys set by the typed fields of spec.snippet, in a
// fixed order. A field that is unset gives no entry, so its key stays the
// user's. The phase settings of a phase that is nil give none either.
func snippetSettings(s synapsev1alpha1.SnippetSettings, access, flow *synapsev1alpha1.SnippetPhase) []snippetSetting {
	var out []snippetSetting
	add := func(path string, value any) { out = append(out, snippetSetting{path, value}) }
	if s.Required != nil {
		add("snippet.required", *s.Required)
	}
	if s.HotReload != nil {
		add("snippet.hot_reload", *s.HotReload)
	}
	if s.ReloadDebounceMs != nil {
		add("snippet.reload_debounce_ms", *s.ReloadDebounceMs)
	}
	if s.MemoryLimitMB != nil {
		add("snippet.memory_limit_mb", *s.MemoryLimitMB)
	}
	if s.DeadlineMs != nil {
		add("snippet.deadline_ms", *s.DeadlineMs)
	}
	if s.BreakerThreshold != nil {
		add("snippet.breaker_threshold", int64(*s.BreakerThreshold))
	}
	if len(s.SharedDicts) > 0 {
		dicts := make([]any, len(s.SharedDicts))
		for i, d := range s.SharedDicts {
			dicts[i] = map[string]any{"name": d.Name, "entries": d.Entries}
		}
		add("snippet.shared_dicts", dicts)
	}
	for _, p := range []struct {
		key   string
		phase *synapsev1alpha1.SnippetPhase
	}{{"access_by_axon", access}, {"flow_by_axon", flow}} {
		if p.phase == nil {
			continue
		}
		base := "snippet." + p.key + "."
		if p.phase.InstructionLimit != nil {
			add(base+"instruction_limit", *p.phase.InstructionLimit)
		}
		if p.phase.DeadlineMs != nil {
			add(base+"deadline_ms", *p.phase.DeadlineMs)
		}
		if p.phase.AllowBlock != nil {
			add(base+"allow_block", *p.phase.AllowBlock)
		}
		if len(p.phase.Filters) > 0 {
			filters := make(map[string]any, len(p.phase.Filters))
			for name, expr := range p.phase.Filters {
				filters[name] = string(expr)
			}
			add(base+"filters", filters)
		}
	}
	return out
}

// snippetSettingKeys turns the settings into owned config keys.
func snippetSettingKeys(settings []snippetSetting, hint string) []ownedConfigKey {
	keys := make([]ownedConfigKey, len(settings))
	for i, s := range settings {
		keys[i] = ownedConfigKey{s.path, hint}
	}
	return keys
}

func setSnippetSettings(cfg map[string]any, settings []snippetSetting) {
	for _, s := range settings {
		setConfig(cfg, s.path, s.value)
	}
}
