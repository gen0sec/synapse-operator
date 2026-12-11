package controllers

import (
	"context"
	"fmt"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// withProxySnippet sets spec.snippet; an empty ConfigMap name leaves that
// phase unset.
func withProxySnippet(access, flow string, accessKeys, flowKeys []string) func(*synapsev1alpha1.SynapseProxySpec) {
	return func(s *synapsev1alpha1.SynapseProxySpec) {
		s.Snippet = &synapsev1alpha1.ProxySnippet{}
		if access != "" {
			s.Snippet.AccessByAxon = &synapsev1alpha1.SnippetPhase{
				ConfigMapRef: synapsev1alpha1.ObjectNameReference{Name: access}, Keys: accessKeys}
		}
		if flow != "" {
			s.Snippet.FlowByAxon = &synapsev1alpha1.SnippetPhase{
				ConfigMapRef: synapsev1alpha1.ObjectNameReference{Name: flow}, Keys: flowKeys}
		}
	}
}

func bothPhases() func(*synapsev1alpha1.SynapseProxySpec) {
	return withProxySnippet("access-snips", "flow-snips", []string{"a.lua", "b.lua"}, []string{"f.lua"})
}

var (
	accessFiles = []string{"axon.access.0.a.0123456789ab.lua", "axon.access.1.b.ba9876543210.lua"}
	flowFiles   = []string{"axon.flow.0.f.00ff00ff00ff.lua"}
)

func TestRenderProxyConfig_Snippet(t *testing.T) {
	in := ProxyConfigInput{Proxy: proxyForConfig(bothPhases()), AccessSnippetFiles: accessFiles, FlowSnippetFiles: flowFiles}
	tree := renderedTree(t, in)
	wantAt(t, tree, "snippet.enabled", true)
	wantList(t, tree, "snippet.access_by_axon.files", []any{"/etc/synapse/config/" + accessFiles[0], "/etc/synapse/config/" + accessFiles[1]})
	wantList(t, tree, "snippet.flow_by_axon.files", []any{"/etc/synapse/config/" + flowFiles[0]})

	t.Run("access only leaves the flow phase out", func(t *testing.T) {
		tr := renderedTree(t, ProxyConfigInput{
			Proxy:              proxyForConfig(withProxySnippet("access-snips", "", []string{"a.lua"}, nil)),
			AccessSnippetFiles: accessFiles[:1],
		})
		wantAt(t, tr, "snippet.enabled", true)
		wantList(t, tr, "snippet.access_by_axon.files", []any{"/etc/synapse/config/" + accessFiles[0]})
		wantAbsent(t, tr, "snippet.flow_by_axon")
	})
	t.Run("flow only leaves the access phase out", func(t *testing.T) {
		tr := renderedTree(t, ProxyConfigInput{
			Proxy:            proxyForConfig(withProxySnippet("", "flow-snips", nil, []string{"f.lua"})),
			FlowSnippetFiles: flowFiles,
		})
		wantAt(t, tr, "snippet.enabled", true)
		wantList(t, tr, "snippet.flow_by_axon.files", []any{"/etc/synapse/config/" + flowFiles[0]})
		wantAbsent(t, tr, "snippet.access_by_axon")
	})
	t.Run("unset renders no snippet key", func(t *testing.T) {
		wantAbsent(t, renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig()}), "snippet")
	})
	t.Run("the rest of spec.config.snippet passes through", func(t *testing.T) {
		raw := `{"snippet": {"required": true, "deadline_ms": 20, "flow_by_axon": {"file": "/x.lua", "deadline_ms": 5}, "access_by_axon": {"instruction_limit": 1000}}}`
		tr := renderedTree(t, ProxyConfigInput{
			Proxy:              proxyForConfig(withProxySnippet("access-snips", "", []string{"a.lua"}, nil), rawConfig(raw)),
			AccessSnippetFiles: accessFiles[:1],
		})
		wantAt(t, tr, "snippet.required", true)
		wantAt(t, tr, "snippet.deadline_ms", float64(20))
		wantAt(t, tr, "snippet.access_by_axon.instruction_limit", float64(1000))
		// The flow phase is not set in spec.snippet, so its raw keys are the user's.
		wantAt(t, tr, "snippet.flow_by_axon.file", "/x.lua")
		wantAt(t, tr, "snippet.flow_by_axon.deadline_ms", float64(5))
		wantAt(t, tr, "snippet.enabled", true)
	})
	t.Run("with spec.snippet unset nothing is owned", func(t *testing.T) {
		raw := `{"snippet": {"enabled": true, "access_by_axon": {"file": "/x.lua"}}}`
		tr := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(rawConfig(raw))})
		wantAt(t, tr, "snippet.enabled", true)
		wantAt(t, tr, "snippet.access_by_axon.file", "/x.lua")
	})
	t.Run("a raw key of a set phase is refused", func(t *testing.T) {
		for key, raw := range map[string]string{
			"snippet.enabled":              `{"snippet": {"enabled": false}}`,
			"snippet.access_by_axon.file":  `{"snippet": {"access_by_axon": {"file": "/x.lua"}}}`,
			"snippet.access_by_axon.files": `{"snippet": {"access_by_axon": {"files": ["/x.lua"]}}}`,
			"snippet.access_by_axon.block": `{"snippet": {"access_by_axon": {"block": "return"}}}`,
			"snippet.flow_by_axon.file":    `{"snippet": {"flow_by_axon": {"file": "/x.lua"}}}`,
			"snippet.flow_by_axon.files":   `{"snippet": {"flow_by_axon": {"files": ["/x.lua"]}}}`,
			"snippet.flow_by_axon.block":   `{"snippet": {"flow_by_axon": {"block": "return"}}}`,
		} {
			_, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(bothPhases(), rawConfig(raw)),
				AccessSnippetFiles: accessFiles, FlowSnippetFiles: flowFiles})
			err := errs.ToAggregate()
			if err == nil || !strings.Contains(err.Error(), "spec.config."+key) || !strings.Contains(err.Error(), "spec.snippet") {
				t.Errorf("%s: err = %v, want it to refuse spec.config.%s and point to spec.snippet", key, err, key)
			}
		}
	})
	t.Run("a set phase with no files is an error", func(t *testing.T) {
		for name, in := range map[string]ProxyConfigInput{
			"both":   {Proxy: proxyForConfig(bothPhases())},
			"access": {Proxy: proxyForConfig(bothPhases()), FlowSnippetFiles: flowFiles},
			"flow":   {Proxy: proxyForConfig(bothPhases()), AccessSnippetFiles: accessFiles},
		} {
			if _, errs := RenderProxyConfig(in); len(errs) == 0 {
				t.Errorf("%s: rendered `files: []`, which Synapse refuses", name)
			}
		}
	})
	t.Run("a new file name rolls the pods", func(t *testing.T) {
		render := func(a, f string) ProxyConfigOutput {
			return renderOK(t, ProxyConfigInput{Proxy: proxyForConfig(bothPhases()),
				AccessSnippetFiles: []string{a}, FlowSnippetFiles: []string{f}})
		}
		base := render("axon.access.0.a.000000000001.lua", "axon.flow.0.f.000000000001.lua")
		for name, other := range map[string]ProxyConfigOutput{
			"access": render("axon.access.0.a.000000000002.lua", "axon.flow.0.f.000000000001.lua"),
			"flow":   render("axon.access.0.a.000000000001.lua", "axon.flow.0.f.000000000002.lua"),
		} {
			if base.Hash == other.Hash {
				t.Errorf("a changed %s snippet file did not change the config hash", name)
			}
		}
	})
}

func TestProxySnippetSecretSize(t *testing.T) {
	big := func(n int) []agentRuleFile {
		return []agentRuleFile{{Name: "axon.flow.0.f.x.lua", Data: make([]byte, n)}}
	}
	if reason, _ := checkProxySecretSize([]byte("a: b\n"), big(100)); reason != "" {
		t.Errorf("a small Secret is refused: %s", reason)
	}
	reason, message := checkProxySecretSize([]byte("a: b\n"), big(agentSecretLimit))
	if reason != ReasonSnippetTooLarge || !strings.Contains(message, "snippet files") {
		t.Errorf("an oversize Secret gives %q (%s), want %s", reason, message, ReasonSnippetTooLarge)
	}
}

func (e *proxyEnv) snippetConfigMap(name string, data map[string]string) *corev1.ConfigMap {
	e.t.Helper()
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: name}, Data: data}
	e.create(cm)
	return cm
}

func (e *proxyEnv) secretNamed(name string) *corev1.Secret {
	e.t.Helper()
	var s corev1.Secret
	if !e.get(name, &s) {
		e.t.Fatalf("no Secret %s", name)
	}
	return &s
}

func snippetKeys(s *corev1.Secret, prefix string) map[string]string {
	out := map[string]string{}
	for k, v := range s.Data {
		if strings.HasPrefix(k, prefix) {
			out[k] = string(v)
		}
	}
	return out
}

// wantNothingChanged is the proxy's version of "keeps what runs": the Secret
// and the Deployment are not written, and no second config Secret appears.
func (e *proxyEnv) wantUntouched(before *appsv1.Deployment, secretName string, rv string) {
	e.t.Helper()
	if got := e.deployment().ResourceVersion; got != before.ResourceVersion {
		e.t.Errorf("the Deployment was written (resourceVersion %s -> %s)", before.ResourceVersion, got)
	}
	if got := e.secretNamed(secretName).ResourceVersion; got != rv {
		e.t.Errorf("the config Secret was written (resourceVersion %s -> %s)", rv, got)
	}
	if names := e.configSecrets(); len(names) != 1 || names[0] != secretName {
		e.t.Errorf("config Secrets = %v, want only %s", names, secretName)
	}
}

func TestProxy_SnippetFromConfigMaps(t *testing.T) {
	e := newProxyEnv(t)
	access := e.snippetConfigMap("access-snips", map[string]string{"a.lua": "return 1", "b.lua": "return 2", "unused.lua": "x"})
	e.snippetConfigMap("flow-snips", map[string]string{"f.lua": "return 9"})
	p := e.running(bothPhases())
	wantCondition(t, p, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)

	first := e.configSecretName()
	secret := e.secretNamed(first)
	if got := snippetKeys(secret, "axon.access."); len(got) != 2 {
		t.Fatalf("access files of the Secret = %v, want two", got)
	}
	if got := snippetKeys(secret, "axon.flow."); len(got) != 1 {
		t.Fatalf("flow files of the Secret = %v, want one", got)
	}
	for k, v := range snippetKeys(secret, "axon.access.") {
		want := map[bool]string{true: "return 1", false: "return 2"}[strings.HasPrefix(k, "axon.access.0.")]
		if v != want {
			t.Errorf("%s holds %q, want %q", k, v, want)
		}
	}
	cfg := string(secret.Data[proxyConfigKey])
	for _, want := range []string{"snippet:", "enabled: true", "access_by_axon:", "flow_by_axon:", "/etc/synapse/config/axon.access.0.a.", "/etc/synapse/config/axon.access.1.b.", "/etc/synapse/config/axon.flow.0.f."} {
		if !strings.Contains(cfg, want) {
			t.Errorf("config.yaml lacks %q:\n%s", want, cfg)
		}
	}
	if len(e.deployment().Spec.Template.Spec.Containers) == 0 {
		t.Fatal("no container")
	}

	change(t, e.k8s, access, func() { access.Data["a.lua"] = "return 3" })
	e.reconcile(p)
	second := e.configSecretName()
	if second == first {
		t.Error("an edit of a snippet did not give a new config Secret, so the pods do not roll")
	}
	if names := e.configSecrets(); len(names) != 1 || names[0] != second {
		t.Errorf("config Secrets after the edit = %v, want only %s", names, second)
	}
	now := e.secretNamed(second)
	fresh := 0
	for k := range snippetKeys(now, "axon.access.") {
		if _, was := secret.Data[k]; !was {
			fresh++
		}
	}
	if fresh != 1 {
		t.Errorf("%d access file names are new after the edit, want 1", fresh)
	}
}

func TestProxy_SnippetSourceNotFound(t *testing.T) {
	for _, phase := range []string{"access", "flow"} {
		t.Run(phase, func(t *testing.T) {
			e := newProxyEnv(t)
			good := e.snippetConfigMap("good", map[string]string{"a.lua": "return 1"})
			_ = good
			mutate := withProxySnippet("late", "good", []string{"a.lua"}, []string{"a.lua"})
			want := "spec.snippet.accessByAxon"
			if phase == "flow" {
				mutate = withProxySnippet("good", "late", []string{"a.lua"}, []string{"a.lua"})
				want = "spec.snippet.flowByAxon"
			}
			p := e.proxy(mutate)
			e.renderRoutes(p)
			e.reconcile(p)
			c := wantCondition(t, p, ConditionConfigValid, metav1.ConditionFalse, ReasonSnippetSourceNotFound)
			if !strings.Contains(c.Message, `"late"`) || !strings.Contains(c.Message, want) {
				t.Errorf("message: %s", c.Message)
			}
			var d appsv1.Deployment
			if e.get("edge", &d) || len(e.configSecrets()) != 0 {
				t.Error("objects were applied although the source is missing")
			}

			e.snippetConfigMap("late", map[string]string{"a.lua": "return 2"})
			e.reconcile(p)
			wantCondition(t, p, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
		})
	}
}

func TestProxy_SnippetMissingSourceKeepsWhatRuns(t *testing.T) {
	e := newProxyEnv(t)
	cm := e.snippetConfigMap("flow-snips", map[string]string{"f.lua": "return 1"})
	p := e.running(withProxySnippet("", "flow-snips", nil, []string{"f.lua"}))
	name := e.configSecretName()
	deploy, rv := e.deployment(), e.secretNamed(name).ResourceVersion

	if err := e.k8s.Delete(e.ctx, cm); err != nil {
		t.Fatal(err)
	}
	e.reconcile(p)
	wantCondition(t, p, ConditionConfigValid, metav1.ConditionFalse, ReasonSnippetSourceNotFound)
	e.wantUntouched(deploy, name, rv)
}

func TestProxy_SnippetKeyNotFound(t *testing.T) {
	e := newProxyEnv(t)
	e.snippetConfigMap("access-snips", map[string]string{"a.lua": "return 1"})
	p := e.proxy(withProxySnippet("access-snips", "", []string{"a.lua", "missing.lua"}, nil))
	e.renderRoutes(p)
	e.reconcile(p)
	c := wantCondition(t, p, ConditionConfigValid, metav1.ConditionFalse, ReasonSnippetKeyNotFound)
	if !strings.Contains(c.Message, `"missing.lua"`) || !strings.Contains(c.Message, `"access-snips"`) {
		t.Errorf("message: %s", c.Message)
	}
	var d appsv1.Deployment
	if e.get("edge", &d) {
		t.Error("a Deployment was applied although a key is missing")
	}
}

func TestProxy_SnippetTooLarge(t *testing.T) {
	e := newProxyEnv(t)
	e.snippetConfigMap("snips", map[string]string{"a.lua": strings.Repeat("x", 256<<10+1)})
	p := e.proxy(withProxySnippet("snips", "", []string{"a.lua"}, nil))
	e.renderRoutes(p)
	e.reconcile(p)
	c := wantCondition(t, p, ConditionConfigValid, metav1.ConditionFalse, ReasonSnippetTooLarge)
	if !strings.Contains(c.Message, `"a.lua"`) || !strings.Contains(c.Message, "256 KiB") {
		t.Errorf("message: %s", c.Message)
	}
	var d appsv1.Deployment
	if e.get("edge", &d) {
		t.Error("a Deployment was applied although a snippet is too large")
	}

	e.snippetConfigMap("ok", map[string]string{"a.lua": strings.Repeat("x", 256<<10)})
	e.edit(p, withProxySnippet("ok", "", []string{"a.lua"}, nil))
	e.reconcile(p)
	wantCondition(t, p, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
}

// The snippet files share the config Secret with config.yaml.
func TestProxy_SnippetsTogetherAreTooLarge(t *testing.T) {
	e := newProxyEnv(t)
	big := strings.Repeat("x", 250<<10)
	e.snippetConfigMap("access-snips", map[string]string{"a1.lua": big, "a2.lua": big})
	e.snippetConfigMap("flow-snips", map[string]string{"f1.lua": big, "f2.lua": big})
	p := e.proxy(withProxySnippet("access-snips", "flow-snips", []string{"a1.lua", "a2.lua"}, []string{"f1.lua", "f2.lua"}))
	e.renderRoutes(p)
	e.reconcile(p)
	c := wantCondition(t, p, ConditionConfigValid, metav1.ConditionFalse, ReasonSnippetTooLarge)
	if !strings.Contains(c.Message, "snippet files") {
		t.Errorf("message: %s", c.Message)
	}
	var d appsv1.Deployment
	if e.get("edge", &d) {
		t.Error("a Deployment was applied although the Secret is too large")
	}
}

func TestProxy_SnippetRefusesARawKey(t *testing.T) {
	e := newProxyEnv(t)
	e.snippetConfigMap("access-snips", map[string]string{"a.lua": "return 1"})
	p := e.proxy(withProxySnippet("access-snips", "", []string{"a.lua"}, nil), rawConfig(`{"snippet": {"access_by_axon": {"file": "/x.lua"}}}`))
	e.renderRoutes(p)
	e.reconcile(p)
	wantCondition(t, p, ConditionConfigValid, metav1.ConditionFalse, ReasonInvalidConfig)
}

// Like TestProxy_FollowsItsInputs: the controller runs in a manager, because
// what it is about is what the watches deliver.
func TestProxy_FollowsItsSnippets(t *testing.T) {
	cfg := apiServer(t)
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                 proxyTestScheme(t),
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Controller:             config.Controller{SkipNameValidation: ptr(true)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := (&SynapseRouteReconciler{Client: mgr.GetClient(), ClusterDomain: "cluster.local"}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	if err := (&SynapseProxyReconciler{Client: mgr.GetClient()}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Errorf("manager: %v", err)
		}
	})

	e := newProxyEnv(t)
	key := client.ObjectKey{Namespace: e.ns, Name: "edge"}
	reason := func(what, want string) {
		t.Helper()
		eventually(t, what, func() string {
			var p synapsev1alpha1.SynapseProxy
			if err := e.k8s.Get(ctx, key, &p); err != nil {
				return err.Error()
			}
			if c := meta.FindStatusCondition(p.Status.Conditions, ConditionConfigValid); c == nil || c.Reason != want {
				return fmt.Sprintf("ConfigValid is %+v, want %s", c, want)
			}
			return ""
		})
	}
	configHas := func(what string, wants ...string) {
		t.Helper()
		eventually(t, what, func() string {
			var d appsv1.Deployment
			if err := e.k8s.Get(ctx, key, &d); err != nil {
				return err.Error()
			}
			var s corev1.Secret
			name := volumeNamed(t, &d, "config").Secret.SecretName
			if err := e.k8s.Get(ctx, client.ObjectKey{Namespace: e.ns, Name: name}, &s); err != nil {
				return err.Error()
			}
			all := ""
			for _, v := range s.Data {
				all += string(v) + "\n"
			}
			for _, w := range wants {
				if !strings.Contains(all, w) {
					return "the config Secret lacks " + w
				}
			}
			return ""
		})
	}

	e.proxy(withProxySnippet("access-snips", "flow-snips", []string{"a.lua"}, []string{"f.lua"}))
	reason("a missing access source is reported", ReasonSnippetSourceNotFound)

	access := e.snippetConfigMap("access-snips", map[string]string{"a.lua": "-- access-1"})
	reason("the access source's arrival is followed, and the flow source is still missing", ReasonSnippetSourceNotFound)
	flow := e.snippetConfigMap("flow-snips", map[string]string{"f.lua": "-- flow-1"})
	configHas("both sources' arrival renders the config", "-- access-1", "-- flow-1")

	change(t, e.k8s, access, func() { access.Data["a.lua"] = "-- access-2" })
	configHas("an edit of the access ConfigMap is followed", "-- access-2")
	change(t, e.k8s, flow, func() { flow.Data["f.lua"] = "-- flow-2" })
	configHas("an edit of the flow ConfigMap is followed", "-- flow-2")
}

// The Secret size check is about the snippet files. A proxy without any
// renders as it did before, whatever the size of its config.
func TestProxy_LargeConfigWithoutSnippetStillRenders(t *testing.T) {
	e := newProxyEnv(t)
	p := e.proxy(rawConfig(`{"logging": {"note": "` + strings.Repeat("x", agentSecretLimit+10_000) + `"}}`))
	e.renderRoutes(p)
	e.reconcile(p)
	wantCondition(t, p, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
}
