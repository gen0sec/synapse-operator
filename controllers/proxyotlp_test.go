package controllers

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

func proxyOTLP(headers ...synapsev1alpha1.OTLPHeader) func(*synapsev1alpha1.SynapseProxySpec) {
	return func(s *synapsev1alpha1.SynapseProxySpec) {
		s.Telemetry = &synapsev1alpha1.ProxyTelemetrySpec{
			OTLP: &synapsev1alpha1.OTLPSpec{Endpoint: otlpURL, Headers: headers},
		}
	}
}

func TestRenderProxyConfig_OTLP(t *testing.T) {
	typed := proxyOTLP(synapsev1alpha1.OTLPHeader{Name: "x-tenant", Value: "blue"}, secretHeader("authorization", "otlp"))
	in := func(token string, mutate ...func(*synapsev1alpha1.SynapseProxySpec)) ProxyConfigInput {
		return ProxyConfigInput{Proxy: proxyForConfig(mutate...), OTLPSecrets: map[string]string{"authorization": token}}
	}

	t.Run("endpoint and headers are rendered", func(t *testing.T) {
		tree := renderedTree(t, in("Bearer t-1\n", typed, rawConfig(`{"telemetry": {"enabled": false}}`)))
		wantAt(t, tree, "telemetry.otlp.endpoint", otlpURL)
		wantAt(t, tree, "telemetry.otlp.headers.x-tenant", "blue")
		wantAt(t, tree, "telemetry.otlp.headers.authorization", "Bearer t-1")
		wantAt(t, tree, "telemetry.enabled", false)
	})

	t.Run("spec.config may not set telemetry.otlp beside it", func(t *testing.T) {
		for _, raw := range []string{
			`{"telemetry": {"otlp": {"endpoint": "http://other.example.test"}}}`,
			`{"telemetry": {"otlp": {"headers": {"a": "b"}}}}`,
		} {
			_, errs := RenderProxyConfig(in("Bearer t-1", typed, rawConfig(raw)))
			err := errs.ToAggregate()
			if err == nil || !strings.Contains(err.Error(), "spec.config.telemetry.otlp") ||
				!strings.Contains(err.Error(), "spec.telemetry.otlp") {
				t.Errorf("%s: err = %v", raw, err)
			}
		}
	})

	t.Run("spec.config.telemetry.otlp passes without the typed field", func(t *testing.T) {
		tree := renderedTree(t, in("", rawConfig(`{"telemetry": {"otlp": {"endpoint": "http://other.example.test"}}}`)))
		wantAt(t, tree, "telemetry.otlp.endpoint", "http://other.example.test")
	})

	t.Run("a value that cannot be sent is refused and not repeated", func(t *testing.T) {
		for name, token := range map[string]string{
			"empty": "", "whitespace": " \n", "two lines": "secretpart\nX-Other: 1", "control character": "secretpart\x00",
		} {
			_, errs := RenderProxyConfig(in(token, typed))
			const field = "spec.telemetry.otlp.headers[1].valueFrom.secretKeyRef"
			if err := errs.ToAggregate(); err == nil || !strings.Contains(err.Error(), field) {
				t.Errorf("%s: err = %v, want it to name %s", name, err, field)
			} else if strings.Contains(err.Error(), "secretpart") {
				t.Errorf("%s: err repeats the value: %v", name, err)
			}
		}
	})

	t.Run("a new token is a new hash", func(t *testing.T) {
		if a, b := renderOK(t, in("Bearer t-1", typed)), renderOK(t, in("Bearer t-2", typed)); a.Hash == b.Hash {
			t.Errorf("the hash did not change: %s", a.Hash)
		}
	})
}

func (e *proxyEnv) secret(name string, data map[string]string) *corev1.Secret {
	e.t.Helper()
	s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: name}, Data: map[string][]byte{}}
	for k, v := range data {
		s.Data[k] = []byte(v)
	}
	e.create(s)
	return s
}

func (e *proxyEnv) mountedConfig() string {
	e.t.Helper()
	var s corev1.Secret
	if !e.get(e.configSecretName(), &s) {
		e.t.Fatal("no config Secret")
	}
	return string(s.Data[proxyConfigKey])
}

func TestProxy_OTLPHeaderFromSecret(t *testing.T) {
	e := newProxyEnv(t)
	token := e.secret("otlp", map[string]string{"authorization": "Bearer t-1\n"})
	p := e.running(proxyOTLP(secretHeader("authorization", "otlp")))

	wantCondition(t, p, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
	if !strings.Contains(e.mountedConfig(), "authorization: Bearer t-1\n") {
		t.Fatalf("the config lacks the header:\n%s", e.mountedConfig())
	}
	before := e.configSecretName()

	change(t, e.k8s, token, func() { token.Data["authorization"] = []byte("Bearer t-2") })
	e.reconcile(p)

	if !strings.Contains(e.mountedConfig(), "Bearer t-2") {
		t.Errorf("the config kept the old token:\n%s", e.mountedConfig())
	}
	if e.configSecretName() == before {
		t.Error("the pods do not roll")
	}
}

func TestProxy_MissingOTLPHeaderSecret(t *testing.T) {
	for name, tc := range map[string]struct {
		data   map[string]string
		reason string
		want   string
	}{
		"no Secret": {nil, ReasonSecretNotFound, `"otlp"`},
		"no key":    {map[string]string{"other": "x"}, ReasonSecretKeyNotFound, `"authorization"`},
		"empty key": {map[string]string{"authorization": ""}, ReasonSecretKeyNotFound, `"authorization"`},
	} {
		t.Run(name, func(t *testing.T) {
			e := newProxyEnv(t)
			if tc.data != nil {
				e.secret("otlp", tc.data)
			}
			p := e.running(proxyOTLP(synapsev1alpha1.OTLPHeader{Name: "a", Value: "b"}, secretHeader("authorization", "otlp")))

			c := wantCondition(t, p, ConditionConfigValid, metav1.ConditionFalse, tc.reason)
			if !strings.Contains(c.Message, tc.want) ||
				!strings.Contains(c.Message, "spec.telemetry.otlp.headers[1].valueFrom.secretKeyRef") {
				t.Errorf("message: %s", c.Message)
			}
			var d appsv1.Deployment
			if e.get("edge", &d) || len(e.configSecrets()) != 0 {
				t.Errorf("something was applied: config Secrets %v", e.configSecrets())
			}
		})
	}
}

func TestProxy_BrokenOTLPHeaderSecretKeepsTheRunningProxy(t *testing.T) {
	for name, tc := range map[string]struct {
		data   map[string]string // nil deletes the Secret
		reason string
	}{
		"Secret deleted": {nil, ReasonSecretNotFound},
		"key removed":    {map[string]string{"other": "x"}, ReasonSecretKeyNotFound},
		"value emptied":  {map[string]string{"authorization": ""}, ReasonSecretKeyNotFound},
	} {
		t.Run(name, func(t *testing.T) {
			e := newProxyEnv(t)
			token := e.secret("otlp", map[string]string{"authorization": "Bearer t-1"})
			p := e.running(proxyOTLP(secretHeader("authorization", "otlp")))
			before, config := e.configSecretName(), e.mountedConfig()
			template := e.deployment().Spec.Template
			secrets := e.configSecrets()
			set := func(data map[string]string) {
				change(t, e.k8s, token, func() {
					token.Data = map[string][]byte{}
					for k, v := range data {
						token.Data[k] = []byte(v)
					}
				})
			}

			if tc.data != nil {
				set(tc.data)
			} else if err := e.k8s.Delete(e.ctx, token); err != nil {
				t.Fatal(err)
			}
			e.reconcile(p)

			wantCondition(t, p, ConditionConfigValid, metav1.ConditionFalse, tc.reason)
			if got := e.configSecretName(); got != before {
				t.Errorf("config Secret %s, want %s", got, before)
			}
			if got := e.mountedConfig(); got != config {
				t.Errorf("the config changed:\n%s", got)
			}
			if got := e.configSecrets(); !slices.Equal(got, secrets) {
				t.Errorf("config Secrets %v, want %v", got, secrets)
			}
			if got := e.deployment().Spec.Template; !equality.Semantic.DeepEqual(got, template) {
				t.Errorf("the pod template changed: %+v", got)
			}

			if tc.data != nil {
				set(map[string]string{"authorization": "Bearer t-1"})
			} else {
				e.secret("otlp", map[string]string{"authorization": "Bearer t-1"})
			}
			e.reconcile(p)

			wantCondition(t, p, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
		})
	}
}

// What Synapse says about a refused config may quote the config.
func TestProxy_RefusedCheckDoesNotRepeatAHeader(t *testing.T) {
	e := newProxyEnv(t)
	e.secret("otlp", map[string]string{"authorization": "Bearer tok_A1\n"})
	p := e.running(proxyOTLP(synapsev1alpha1.OTLPHeader{Name: "x-key", Value: "literal-9"}, secretHeader("authorization", "otlp")))
	events := e.withChecker(real)

	e.refusedWith(p, "error: telemetry: bad headers Bearer tok_A1 and literal-9\n")

	c := wantCondition(t, p, ConditionConfigValid, metav1.ConditionFalse, ReasonCheckConfigFailed)
	wantRedacted(t, append(drain(events), c.Message, jsonOf(t, p.Status)),
		"bad headers [redacted] and [redacted]", "tok_A1", "literal-9")
}

func (e *proxyEnv) refusedWith(p *synapsev1alpha1.SynapseProxy, message string) {
	e.t.Helper()
	e.debug(p, "debug")
	e.reconcile(p)
	job := e.onlyCheckJob()
	e.reconcile(p) // the candidate, which the pod needs
	e.ran(job, 1, message)
	e.reconcile(p)
}

func jsonOf(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func wantRedacted(t *testing.T, said []string, want string, secrets ...string) {
	t.Helper()
	all := strings.Join(said, "\n")
	if !strings.Contains(all, want) {
		t.Errorf("want %q, have:\n%s", want, all)
	}
	for _, v := range secrets {
		if strings.Contains(all, v) {
			t.Errorf("%q is repeated:\n%s", v, all)
		}
	}
}

// mountedSecrets is a proxy that runs on a config holding an API key, a
// header and the captcha keys, whose own Secrets are then deleted: only the config still has them.
func (e *proxyEnv) mountedSecrets(p *synapsev1alpha1.SynapseProxy, secrets ...*corev1.Secret) {
	e.t.Helper()
	e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) {
		proxyOTLP(secretHeader("authorization", "otlp"))(s)
		proxyCaptcha()(s)
		s.Platform = &synapsev1alpha1.PlatformSpec{
			APIKeySecretRef: &synapsev1alpha1.SecretKeyReference{Name: "creds", Key: "API_KEY"},
		}
	})
	e.reconcile(p)
	wantCondition(e.t, p, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
	for _, s := range secrets {
		if err := e.k8s.Delete(e.ctx, s); err != nil {
			e.t.Fatal(err)
		}
	}
}

func (e *proxyEnv) userSecrets() []*corev1.Secret {
	e.t.Helper()
	return []*corev1.Secret{
		e.secret("otlp", map[string]string{"authorization": "Bearer tok_A1"}),
		e.secret("creds", map[string]string{"API_KEY": "key-7"}),
		e.secret("captcha", captchaData()),
	}
}

const (
	quotedConfig   = "error: bad config: Bearer tok_A1 with key-7, " + captchaSite + " " + captchaSecret + " " + captchaJWT + "\n"
	redactedConfig = "bad config: [redacted] with [redacted], [redacted] [redacted] [redacted]"
)

func TestRoutesCheck_RefusalDoesNotRepeatTheMountedConfig(t *testing.T) {
	e := newProxyEnv(t)
	secrets := e.userSecrets()
	p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckRequired))
	e.mountedSecrets(p, secrets...)
	events := e.withRoutesChecker(real)

	e.route(p, "shop.example.com", nil)
	job := e.checkRoutes(p)
	e.ran(job, 1, quotedConfig)
	e.renderRoutes(p)
	e.reloaded(p)

	if p.Status.RoutesCheck == nil || p.Status.RoutesCheck.Result != synapsev1alpha1.ConfigCheckFailed {
		t.Fatalf("status.routesCheck is %+v", p.Status.RoutesCheck)
	}
	wantRedacted(t, append(drain(events), jsonOf(t, p.Status)), redactedConfig, "tok_A1", "key-7", captchaSite, captchaSecret, captchaJWT)
}

func TestTenantStep_RefusalDoesNotRepeatTheMountedConfig(t *testing.T) {
	e := newProxyEnv(t)
	secrets := e.userSecrets()
	p, events := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	e.mountedSecrets(p, secrets...)
	e.tenantCM("tenant", page("<p>x</p>"))
	claims := []string{"a.example.com=tenant"}

	e.ran(e.tenantCheck(p, claims...), 1, quotedConfig)
	e.tenantRun(p, claims...)

	ledger := e.ledger(p)
	if got := ledger[e.ns+"/tenant"].Result; got != "Failed" {
		t.Fatalf("the verdict is %q", got)
	}
	wantRedacted(t, append(drain(events), jsonOf(t, ledger)), redactedConfig, "tok_A1", "key-7", captchaSite, captchaSecret, captchaJWT)
}

func TestProxyConfigRedactions(t *testing.T) {
	for name, tc := range map[string]struct {
		config string
		want   []string
	}{
		"nothing secret": {"proxy:\n  h2c: true\n", nil},
		"not a config":   {"\t", nil},
		"the API key":    {"platform:\n  api_key: k-1\n", []string{"k-1"}},
		"every header":   {"telemetry:\n  otlp:\n    headers:\n      a: v-1\n      b: v-2\n", []string{"v-1", "v-2"}},
		"both":           {"platform:\n  api_key: k-1\ntelemetry:\n  otlp:\n    headers:\n      a: v-1\n", []string{"k-1", "v-1"}},
		"captcha keys beside an odd telemetry": {"telemetry: x\nproxy:\n  captcha:\n    secret_key: k-2\n    jwt_secret: j-3\n",
			[]string{"j-3", "k-2"}},
		"values that are not":    {"platform:\n  api_key: \"\"\ntelemetry:\n  otlp:\n    headers:\n      a: null\n", nil},
		"telemetry that is text": {"platform:\n  api_key: k-1\ntelemetry: x\n", []string{"k-1"}},
		"otlp that is text":      {"platform:\n  api_key: k-1\ntelemetry:\n  otlp: x\n", []string{"k-1"}},
		"headers that are text":  {"platform:\n  api_key: k-1\ntelemetry:\n  otlp:\n    headers: x\n", []string{"k-1"}},
		"platform that is text":  {"platform: x\ntelemetry:\n  otlp:\n    headers:\n      a: v-1\n", []string{"v-1"}},
		"the captcha keys": {"proxy:\n  captcha:\n    provider: turnstile\n    site_key: s-1\n    secret_key: k-2\n    jwt_secret: j-3\n",
			[]string{"j-3", "k-2", "s-1"}},
		"captcha settings that are not text": {"platform:\n  api_key: k-1\nproxy:\n  captcha:\n    site_key: 7\n    jwt_secret: null\n",
			[]string{"k-1"}},
		"a captcha that is not a section": {"platform:\n  api_key: k-1\nproxy:\n  captcha: none\n", []string{"k-1"}},
	} {
		t.Run(name, func(t *testing.T) {
			got := proxyConfigRedactions([]byte(tc.config))
			slices.Sort(got)
			if !slices.Equal(got, tc.want) {
				t.Errorf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestProxy_SecretValuesStayInTheConfigSecret(t *testing.T) {
	e := newProxyEnv(t)
	e.userSecrets()
	p := e.running(proxyOTLP(synapsev1alpha1.OTLPHeader{Name: "x-key", Value: "blue"}, secretHeader("authorization", "otlp")),
		func(s *synapsev1alpha1.SynapseProxySpec) {
			s.Platform = &synapsev1alpha1.PlatformSpec{
				APIKeySecretRef: &synapsev1alpha1.SecretKeyReference{Name: "creds", Key: "API_KEY"},
			}
		}, proxyCaptcha())
	if !strings.Contains(e.mountedConfig(), "Bearer tok_A1") || !strings.Contains(e.mountedConfig(), captchaJWT) {
		t.Fatalf("the config lacks the header:\n%s", e.mountedConfig())
	}
	events := e.withChecker(real)
	e.refusedWith(p, quotedConfig)

	said := append(drain(events), jsonOf(t, p), jsonOf(t, e.deployment()), jsonOf(t, e.onlyCheckJob()))
	// The companions of the check: whatever else the operator wrote.
	var maps corev1.ConfigMapList
	var secrets corev1.SecretList
	for _, list := range []client.ObjectList{&maps, &secrets} {
		if err := e.k8s.List(e.ctx, list, client.InNamespace(e.ns)); err != nil {
			t.Fatal(err)
		}
	}
	said = append(said, jsonOf(t, maps))
	for _, s := range secrets.Items {
		if s.Name == "otlp" || s.Name == "creds" || s.Name == "captcha" || s.Labels[proxyPartLabel] == proxyPartConfig {
			continue
		}
		for _, v := range s.Data {
			said = append(said, string(v))
		}
	}
	wantRedacted(t, said, redactedConfig, "tok_A1", "key-7", captchaSite, captchaSecret, captchaJWT)
}
