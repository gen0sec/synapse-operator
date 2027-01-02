package controllers

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

const (
	captchaSite   = "site-abc"
	captchaSecret = "sk-123"
	captchaJWT    = "jwt-0123456789abcdef0123456789abcdef"
)

// proxyCaptcha is a Turnstile captcha with all three keys in the Secret
// "captcha".
func proxyCaptcha(mutate ...func(*synapsev1alpha1.ProxyCaptchaSpec)) func(*synapsev1alpha1.SynapseProxySpec) {
	return func(s *synapsev1alpha1.SynapseProxySpec) {
		s.Captcha = &synapsev1alpha1.ProxyCaptchaSpec{
			Provider:           "turnstile",
			SiteKeySecretRef:   &synapsev1alpha1.SecretKeyReference{Name: "captcha", Key: "site"},
			SecretKeySecretRef: &synapsev1alpha1.SecretKeyReference{Name: "captcha", Key: "secret"},
			JWTSecretSecretRef: &synapsev1alpha1.SecretKeyReference{Name: "captcha", Key: "jwt"},
		}
		for _, m := range mutate {
			m(s.Captcha)
		}
	}
}

func inlineSiteKey(key string) func(*synapsev1alpha1.ProxyCaptchaSpec) {
	return func(c *synapsev1alpha1.ProxyCaptchaSpec) { c.SiteKey, c.SiteKeySecretRef = key, nil }
}

func captchaData() map[string]string {
	return map[string]string{"site": captchaSite, "secret": captchaSecret, "jwt": captchaJWT}
}

func captchaKeys() ProxyCaptchaSecrets {
	return ProxyCaptchaSecrets{SiteKey: captchaSite, SecretKey: captchaSecret, JWTSecret: captchaJWT}
}

func TestRenderProxyConfig_Captcha(t *testing.T) {
	in := func(keys ProxyCaptchaSecrets, mutate ...func(*synapsev1alpha1.SynapseProxySpec)) ProxyConfigInput {
		return ProxyConfigInput{Proxy: proxyForConfig(append([]func(*synapsev1alpha1.SynapseProxySpec){proxyCaptcha()}, mutate...)...),
			CaptchaSecrets: keys}
	}

	t.Run("the keys are rendered without the line break of a file", func(t *testing.T) {
		tree := renderedTree(t, in(ProxyCaptchaSecrets{SiteKey: captchaSite + "\n", SecretKey: " " + captchaSecret + "\r\n",
			JWTSecret: captchaJWT + "\n"}))
		wantAt(t, tree, "proxy.captcha.provider", "turnstile")
		wantAt(t, tree, "proxy.captcha.site_key", captchaSite)
		wantAt(t, tree, "proxy.captcha.secret_key", captchaSecret)
		wantAt(t, tree, "proxy.captcha.jwt_secret", captchaJWT)
	})

	t.Run("an inline site key", func(t *testing.T) {
		keys := captchaKeys()
		keys.SiteKey = "not-read"
		tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(proxyCaptcha(inlineSiteKey(" inline-site "))),
			CaptchaSecrets: keys})
		wantAt(t, tree, "proxy.captcha.site_key", "inline-site")
	})

	refused := func(t *testing.T, input ProxyConfigInput, path, detail string) {
		t.Helper()
		_, errs := RenderProxyConfig(input)
		err := errs.ToAggregate()
		if err == nil || len(errs) != 1 || errs[0].Field != path || !strings.Contains(errs[0].Detail, detail) {
			t.Errorf("err = %v, want one at %s with %q", err, path, detail)
		} else if strings.Contains(err.Error(), "hidden") {
			t.Errorf("err repeats the value: %v", err)
		}
	}

	t.Run("a value Synapse cannot use is refused and not repeated", func(t *testing.T) {
		for name, tc := range map[string]struct {
			set  func(*ProxyCaptchaSecrets, string)
			path string
		}{
			"site key":   {func(k *ProxyCaptchaSecrets, v string) { k.SiteKey = v }, "spec.captcha.siteKeySecretRef"},
			"secret key": {func(k *ProxyCaptchaSecrets, v string) { k.SecretKey = v }, "spec.captcha.secretKeySecretRef"},
			"jwt secret": {func(k *ProxyCaptchaSecrets, v string) { k.JWTSecret = v }, "spec.captcha.jwtSecretSecretRef"},
		} {
			for kind, value := range map[string]string{
				"empty": "", "whitespace": " \n",
				"two lines":           "hidden-0123456789abcdef\nhidden-0123456789abcdef",
				"line separator":      "hidden-0123456789abcdef\u2028hidden-0123456789abcdef",
				"paragraph separator": "hidden-0123456789abcdef\u2029hidden-0123456789abcdef",
				"control character":   "hidden-0123456789abcdef0123456789abcdef\x00",
				"not text":            "hidden-0123456789abcdef0123456789abcdef\xff",
			} {
				t.Run(name+" "+kind, func(t *testing.T) {
					keys := captchaKeys()
					tc.set(&keys, value)
					refused(t, in(keys), tc.path, "")
				})
			}
		}
		refused(t, ProxyConfigInput{Proxy: proxyForConfig(proxyCaptcha(inlineSiteKey("  "))), CaptchaSecrets: captchaKeys()},
			"spec.captcha.siteKey", "empty")
	})

	t.Run("a jwt secret under 32 characters is refused", func(t *testing.T) {
		for name, jwt := range map[string]string{
			"31 characters":             "hidden" + strings.Repeat("x", 25),
			"31 characters with spaces": "  hidden" + strings.Repeat("x", 25) + "  \n",
			"31 characters in 56 bytes": "hidden" + strings.Repeat("\u00e9", 25),
		} {
			t.Run(name, func(t *testing.T) {
				keys := captchaKeys()
				keys.JWTSecret = jwt
				refused(t, in(keys), "spec.captcha.jwtSecretSecretRef", "at least 32 characters")
				_, errs := RenderProxyConfig(in(keys))
				if strings.Contains(fmt.Sprint(errs), "31") {
					t.Errorf("err gives the length: %v", errs)
				}
			})
		}
		for _, jwt := range []string{strings.Repeat("x", 32), strings.Repeat("\u00e9", 32)} {
			keys := captchaKeys()
			keys.JWTSecret = jwt
			renderOK(t, in(keys))
		}
	})

	// The keys the operator writes, or that would override or drop them.
	owned := map[string]string{
		"enabled": "false", "provider": `"recaptcha"`, "site_key": `"s"`, "secret_key": `"s"`, "jwt_secret": `"s"`,
		"secret_key_file": `"/run/s"`, "jwt_secret_file": `"/run/j"`,
	}

	t.Run("spec.config may not set what spec.captcha sets", func(t *testing.T) {
		for key, value := range owned {
			_, errs := RenderProxyConfig(in(captchaKeys(), rawConfig(`{"proxy": {"captcha": {"`+key+`": `+value+`}}}`)))
			err := errs.ToAggregate()
			if err == nil || !strings.Contains(err.Error(), "spec.config.proxy.captcha."+key+":") ||
				!strings.Contains(err.Error(), "spec.captcha") {
				t.Errorf("%s: err = %v", key, err)
			}
		}
	})

	t.Run("spec.config may not replace a captcha section with something else", func(t *testing.T) {
		for _, config := range []string{
			`{"proxy": null}`, `{"proxy": "x"}`, `{"proxy": ["x"]}`,
			`{"proxy": {"captcha": null}}`, `{"proxy": {"captcha": "x"}}`, `{"proxy": {"captcha": ["x"]}}`,
		} {
			_, errs := RenderProxyConfig(in(captchaKeys(), rawConfig(config)))
			if len(errs) == 0 || !strings.HasPrefix(errs[0].Field, "spec.config.proxy") {
				t.Errorf("%s: errs = %v", config, errs)
			}
		}
	})

	t.Run("spec.config keeps them all without spec.captcha", func(t *testing.T) {
		for key, value := range owned {
			renderOK(t, ProxyConfigInput{Proxy: proxyForConfig(rawConfig(`{"proxy": {"captcha": {"` + key + `": ` + value + `}}}`))})
		}
	})

	t.Run("the other captcha settings stay the user's", func(t *testing.T) {
		tree := renderedTree(t, in(captchaKeys(), rawConfig(`{"proxy": {"captcha": {
			"token_ttl": 60, "cache_ttl": 30, "one_shot": true, "verify_url": "https://verify.example.test"}}}`)))
		wantAt(t, tree, "proxy.captcha.token_ttl", float64(60))
		wantAt(t, tree, "proxy.captcha.cache_ttl", float64(30))
		wantAt(t, tree, "proxy.captcha.one_shot", true)
		wantAt(t, tree, "proxy.captcha.verify_url", "https://verify.example.test")
		wantAt(t, tree, "proxy.captcha.jwt_secret", captchaJWT)
	})
}

func TestProxy_CaptchaKeysFromSecrets(t *testing.T) {
	e := newProxyEnv(t)
	keys := e.secret("captcha", captchaData())
	p := e.running(proxyCaptcha())

	wantCondition(t, p, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
	for _, line := range []string{"provider: turnstile", "site_key: " + captchaSite, "secret_key: " + captchaSecret,
		"jwt_secret: " + captchaJWT} {
		if !strings.Contains(e.mountedConfig(), line) {
			t.Fatalf("the config lacks %q:\n%s", line, e.mountedConfig())
		}
	}

	for _, key := range []string{"site", "secret", "jwt"} {
		before := e.configSecretName()
		rotated := "rotated-" + key + "-0123456789abcdef0123456789"
		change(t, e.k8s, keys, func() { keys.Data[key] = []byte(rotated) })
		e.reconcile(p)

		if !strings.Contains(e.mountedConfig(), rotated) {
			t.Errorf("%s: the config kept the old value:\n%s", key, e.mountedConfig())
		}
		if e.configSecretName() == before {
			t.Errorf("%s: the pods do not roll", key)
		}
	}
}

func TestProxy_MissingCaptchaSecret(t *testing.T) {
	without := func(key string) map[string]string {
		data := captchaData()
		delete(data, key)
		return data
	}
	empty := captchaData()
	empty["jwt"] = ""
	short := captchaData()
	short["jwt"] = "too-short"
	for name, tc := range map[string]struct {
		data   map[string]string
		reason string
		want   []string
	}{
		"no Secret":     {nil, ReasonSecretNotFound, []string{`"captcha"`, "spec.captcha.siteKeySecretRef"}},
		"no site key":   {without("site"), ReasonSecretKeyNotFound, []string{`"site"`, "spec.captcha.siteKeySecretRef"}},
		"no secret key": {without("secret"), ReasonSecretKeyNotFound, []string{`"secret"`, "spec.captcha.secretKeySecretRef"}},
		"no jwt secret": {without("jwt"), ReasonSecretKeyNotFound, []string{`"jwt"`, "spec.captcha.jwtSecretSecretRef"}},
		"empty key":     {empty, ReasonSecretKeyNotFound, []string{`"jwt"`, "spec.captcha.jwtSecretSecretRef"}},
		"short jwt secret": {short, ReasonInvalidConfig,
			[]string{"at least 32 characters", "spec.captcha.jwtSecretSecretRef"}},
	} {
		t.Run(name, func(t *testing.T) {
			e := newProxyEnv(t)
			if tc.data != nil {
				e.secret("captcha", tc.data)
			}
			p := e.running(proxyCaptcha())

			c := wantCondition(t, p, ConditionConfigValid, metav1.ConditionFalse, tc.reason)
			for _, want := range tc.want {
				if !strings.Contains(c.Message, want) {
					t.Errorf("message lacks %q: %s", want, c.Message)
				}
			}
			if strings.Contains(c.Message, "too-short") {
				t.Errorf("message repeats the value: %s", c.Message)
			}
			var d appsv1.Deployment
			if e.get("edge", &d) || len(e.configSecrets()) != 0 {
				t.Errorf("something was applied: config Secrets %v", e.configSecrets())
			}
		})
	}
}

func TestProxy_BrokenCaptchaSecretKeepsTheRunningProxy(t *testing.T) {
	with := func(key, value string) map[string]string {
		data := captchaData()
		data[key] = value
		return data
	}
	removed := captchaData()
	delete(removed, "secret")
	for name, tc := range map[string]struct {
		data   map[string]string // nil deletes the Secret
		reason string
	}{
		"Secret deleted":   {nil, ReasonSecretNotFound},
		"key removed":      {removed, ReasonSecretKeyNotFound},
		"value emptied":    {with("jwt", ""), ReasonSecretKeyNotFound},
		"two lines":        {with("site", "site-a\nsite-b"), ReasonInvalidConfig},
		"short jwt secret": {with("jwt", "too-short"), ReasonInvalidConfig},
	} {
		t.Run(name, func(t *testing.T) {
			e := newProxyEnv(t)
			keys := e.secret("captcha", captchaData())
			p := e.running(proxyCaptcha())
			before, config := e.configSecretName(), e.mountedConfig()
			template := e.deployment().Spec.Template
			secrets := e.configSecrets()
			set := func(data map[string]string) {
				change(t, e.k8s, keys, func() {
					keys.Data = map[string][]byte{}
					for k, v := range data {
						keys.Data[k] = []byte(v)
					}
				})
			}

			if tc.data != nil {
				set(tc.data)
			} else if err := e.k8s.Delete(e.ctx, keys); err != nil {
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
				set(captchaData())
			} else {
				e.secret("captcha", captchaData())
			}
			e.reconcile(p)

			wantCondition(t, p, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
		})
	}
}

// fetchedKeys turns a captcha into a gen0sec one whose keys Synapse fetches.
func fetchedKeys(c *synapsev1alpha1.ProxyCaptchaSpec) {
	*c = synapsev1alpha1.ProxyCaptchaSpec{Provider: "gen0sec"}
}

func platformAPIKey(s *synapsev1alpha1.SynapseProxySpec) {
	s.Platform = &synapsev1alpha1.PlatformSpec{APIKeySecretRef: &synapsev1alpha1.SecretKeyReference{Name: "platform", Key: "api-key"}}
}

func TestRenderProxyConfig_Gen0secCaptcha(t *testing.T) {
	gen0sec := func(c *synapsev1alpha1.ProxyCaptchaSpec) { c.Provider = "gen0sec" }
	withBaseURL := func(c *synapsev1alpha1.ProxyCaptchaSpec) { c.BaseURL = "https://captcha.example.com" }

	t.Run("without keys only the provider is rendered, next to the API key", func(t *testing.T) {
		tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(proxyCaptcha(fetchedKeys), platformAPIKey),
			APIKey: "test-api-key"})
		wantAt(t, tree, "proxy.captcha.provider", "gen0sec")
		wantAt(t, tree, "platform.api_key", "test-api-key")
		wantAt(t, tree, "proxy.captcha.token_ttl", float64(7200))
		for _, key := range []string{"site_key", "secret_key", "jwt_secret", "base_url"} {
			wantAbsent(t, tree, "proxy.captcha."+key)
		}
	})

	t.Run("static keys and a base URL are rendered", func(t *testing.T) {
		tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(proxyCaptcha(gen0sec, withBaseURL)),
			CaptchaSecrets: captchaKeys()})
		wantAt(t, tree, "proxy.captcha.provider", "gen0sec")
		wantAt(t, tree, "proxy.captcha.base_url", "https://captcha.example.com")
		wantAt(t, tree, "proxy.captcha.site_key", captchaSite)
		wantAt(t, tree, "proxy.captcha.secret_key", captchaSecret)
		wantAt(t, tree, "proxy.captcha.jwt_secret", captchaJWT)
	})

	t.Run("a base URL with fetched keys", func(t *testing.T) {
		tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(proxyCaptcha(fetchedKeys, withBaseURL), platformAPIKey),
			APIKey: "test-api-key"})
		wantAt(t, tree, "proxy.captcha.base_url", "https://captcha.example.com")
	})

	t.Run("a partial set of keys is refused", func(t *testing.T) {
		_, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(proxyCaptcha(gen0sec,
			func(c *synapsev1alpha1.ProxyCaptchaSpec) { c.SecretKeySecretRef = nil })), CaptchaSecrets: ProxyCaptchaSecrets{
			SiteKey: captchaSite, JWTSecret: captchaJWT}})
		if len(errs) != 1 || errs[0].Field != "spec.captcha.secretKeySecretRef" {
			t.Errorf("errs = %v", errs)
		}
	})

	baseURLConfig := rawConfig(`{"proxy": {"captcha": {"base_url": "https://other.example.com"}}}`)

	t.Run("spec.config may not set the base URL that spec.captcha sets", func(t *testing.T) {
		_, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(proxyCaptcha(fetchedKeys, withBaseURL),
			platformAPIKey, baseURLConfig), APIKey: "test-api-key"})
		err := errs.ToAggregate()
		if err == nil || !strings.Contains(err.Error(), "spec.config.proxy.captcha.base_url:") ||
			!strings.Contains(err.Error(), "spec.captcha.baseURL") {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("spec.config keeps the base URL without spec.captcha.baseURL", func(t *testing.T) {
		tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(proxyCaptcha(fetchedKeys), platformAPIKey,
			baseURLConfig), APIKey: "test-api-key"})
		wantAt(t, tree, "proxy.captcha.base_url", "https://other.example.com")
	})

	for setting, config := range map[string]string{
		"platform.enabled":  `{"platform": {"enabled": false}}`,
		"platform.base_url": `{"platform": {"base_url": ""}}`,
	} {
		t.Run("fetched keys are refused with "+setting+" off", func(t *testing.T) {
			_, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(proxyCaptcha(fetchedKeys), platformAPIKey,
				rawConfig(config)), APIKey: "test-api-key"})
			if len(errs) != 1 || errs[0].Field != "spec.config."+setting {
				t.Errorf("errs = %v", errs)
			}
		})

		t.Run("static keys allow "+setting+" off", func(t *testing.T) {
			renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(proxyCaptcha(gen0sec), rawConfig(config)),
				CaptchaSecrets: captchaKeys()})
		})
	}

	t.Run("spec.config may not set keys, also without spec.captcha keys", func(t *testing.T) {
		_, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(proxyCaptcha(fetchedKeys), platformAPIKey,
			rawConfig(`{"proxy": {"captcha": {"site_key": "s"}}}`)), APIKey: "test-api-key"})
		if len(errs) != 1 || errs[0].Field != "spec.config.proxy.captcha.site_key" {
			t.Errorf("errs = %v", errs)
		}
	})
}

func TestProxyCaptchaSecretNames_Gen0secWithoutKeys(t *testing.T) {
	if names := proxyCaptchaSecretNames(&synapsev1alpha1.ProxyCaptchaSpec{Provider: "gen0sec"}); len(names) != 0 {
		t.Errorf("names = %v", names)
	}
}

func TestProxy_Gen0secCaptchaWithoutKeys(t *testing.T) {
	e := newProxyEnv(t)
	e.secret("platform", map[string]string{"api-key": "test-api-key"})
	p := e.running(proxyCaptcha(fetchedKeys), platformAPIKey)

	wantCondition(t, p, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
	config := e.mountedConfig()
	for _, line := range []string{"provider: gen0sec", "api_key: test-api-key"} {
		if !strings.Contains(config, line) {
			t.Errorf("the config lacks %q:\n%s", line, config)
		}
	}
	for _, key := range []string{"site_key", "secret_key", "jwt_secret"} {
		if strings.Contains(config, key) {
			t.Errorf("the config holds %s:\n%s", key, config)
		}
	}
}
