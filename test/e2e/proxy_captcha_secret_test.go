//go:build e2e

package e2e

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// The keys of spec.captcha reach Synapse and nowhere else. A backend stands in
// for the provider through proxy.captcha.verify_url, so no provider is called:
// a challenge token the test signs with the JWT secret is answered, and
// Synapse sends the site key and the secret key it was started with to the
// stand-in. The dummy values have "_" and capitals, so no object name can hold
// one.
func TestProxyCaptchaKeysFromSecrets(t *testing.T) {
	const (
		sink      = "captcha-sink"
		verifyURL = `"proxy":{"captcha":{"verify_url":"http://` + sink + `.` + appsNamespace + `.svc.cluster.local/siteverify"}}`
		inline    = "E2E_Site_Key_Inline"
		siteKey   = "E2E_Site_Key_From_Secret"
		secretKey = "E2E_Secret_Key_Alpha"
		jwtFirst  = "E2E_Jwt_Secret_First_0123456789_abcdef"
		jwtSecond = "E2E_Jwt_Secret_Second_0123456789_abcdef"
		// 29 characters: neither it nor its length may be repeated.
		jwtShort = "E2E_Jwt_Secret_Too_Short_Abcd"
	)
	values := []string{siteKey, secretKey, jwtFirst, jwtSecond, jwtShort}

	c := newCluster(t)
	cfg, err := clientcmd.BuildConfigFromFlags("", env(t, "E2E_KUBECONFIG"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.Timeout = 30 * time.Second
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}

	// The proxy runs before it has a captcha, so that the Secrets are there
	// when spec.captcha first names them.
	c.startCheckedProxy(t, func(spec *synapsev1alpha1.SynapseProxySpec) {
		spec.Service = &synapsev1alpha1.ProxyServiceSpec{Type: corev1.ServiceTypeLoadBalancer}
		rawConfig(`{` + verifyURL + `}`)(spec)
	})
	c.create(t, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: appsNamespace}})
	c.create(t, c.backend(sink)...)
	keys := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: proxyNamespace, Name: "captcha-keys"},
		Data:       map[string][]byte{"site": []byte(siteKey + "\n"), "secret": []byte(secretKey + "\n")},
	}
	jwtSecret := func(value string) *corev1.Secret {
		return &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: proxyNamespace, Name: "captcha-jwt"},
			Data:       map[string][]byte{"jwt": []byte(value)},
		}
	}
	jwt := jwtSecret(jwtFirst)
	c.create(t, keys, jwt)
	eventually(t, afterASync, "the proxy becomes ready", c.ready)

	// sent is the form the stand-in was last posted.
	sent := func() (url.Values, error) {
		raw, err := cs.CoreV1().Services(appsNamespace).ProxyGet("http", sink, "80", "siteverify", nil).DoRaw(c.ctx)
		if err != nil {
			return nil, err
		}
		return url.ParseQuery(string(raw))
	}
	answers := 0
	// verify answers a challenge with a token signed with secret, and returns
	// the token, the answer given and what the proxy replied.
	verify := func(secret string) (string, string, *http.Response, error) {
		answers++
		response := fmt.Sprintf("e2e-answer-%d", answers)
		token := challengeToken(t, secret, response)
		requests := &http.Client{
			Timeout: 10 * time.Second,
			Transport: &http.Transport{
				DisableKeepAlives: true,
				DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
					return (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, network, c.httpAddr)
				},
			},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
		resp, err := requests.PostForm("http://captcha.e2e.test/cgi-bin/captcha/verify",
			url.Values{"captcha_response": {response}, "jwt_token": {token}, "original_url": {"/after"}})
		if err != nil {
			return "", "", nil, err
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return token, response, resp, nil
	}
	// solves fails the test unless Synapse takes a token of jwtKey and asks the
	// stand-in with the site key and the secret key.
	solves := func(jwtKey, site string) {
		t.Helper()
		eventually(t, soon, "a challenge is solved", func() string {
			token, response, resp, err := verify(jwtKey)
			if err != nil {
				return err.Error()
			}
			cookies := strings.Join(resp.Header.Values("Set-Cookie"), "; ")
			if resp.StatusCode != http.StatusFound || !strings.Contains(cookies, "captcha_token="+token) {
				return fmt.Sprintf("status %d, Location %q, Set-Cookie %q", resp.StatusCode, resp.Header.Get("Location"), cookies)
			}
			form, err := sent()
			if err != nil {
				return err.Error()
			}
			for key, want := range map[string]string{
				"response": response, "secret": secretKey, "sitekey": site, "remoteip": challengedIP,
			} {
				if got := form.Get(key); got != want {
					return fmt.Sprintf("the provider was sent %s=%q, want %q", key, got, want)
				}
			}
			return ""
		})
	}
	// forged fails the test if Synapse takes a token of jwtKey.
	forged := func(jwtKey string) {
		t.Helper()
		_, response, resp, err := verify(jwtKey)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusFound || resp.Header.Get("Location") != "/" || len(resp.Header.Values("Set-Cookie")) != 0 {
			t.Errorf("a token of another JWT secret gets %d %v", resp.StatusCode, resp.Header)
		}
		form, err := sent()
		if err != nil {
			t.Fatal(err)
		}
		if form.Get("response") == response {
			t.Error("the provider was asked about a token of another JWT secret")
		}
	}
	// mounted fails the test unless the config Secret the pods mount holds what
	// was set.
	mounted := func(site, jwtKey string) {
		t.Helper()
		s, err := c.secret(proxyNamespace, configSecret(c.deployment(t)))
		if err != nil {
			t.Fatal(err)
		}
		var config struct {
			Proxy struct {
				Captcha map[string]any `json:"captcha"`
			} `json:"proxy"`
		}
		if err := yaml.Unmarshal(s.Data["config.yaml"], &config); err != nil {
			t.Fatal(err)
		}
		for key, want := range map[string]string{
			"provider": "hcaptcha", "site_key": site, "secret_key": secretKey, "jwt_secret": jwtKey,
		} {
			if got := config.Proxy.Captcha[key]; got != want {
				t.Errorf("proxy.captcha.%s is %q, want %q", key, got, want)
			}
		}
	}
	noValue := func(what string, obj any) {
		t.Helper()
		raw, ok := obj.([]byte)
		if !ok {
			var err error
			if raw, err = json.Marshal(obj); err != nil {
				t.Fatal(err)
			}
		}
		for _, value := range values {
			if strings.Contains(string(raw), value) {
				t.Errorf("%s holds %s: %s", what, value, raw)
			}
		}
	}
	quietOutside := func() {
		t.Helper()
		var events corev1.EventList
		if err := c.k8s.List(c.ctx, &events); err != nil {
			t.Fatal(err)
		}
		noValue("an event", events.Items)
		var operator corev1.PodList
		if err := c.k8s.List(c.ctx, &operator, client.InNamespace(operatorNamespace),
			client.MatchingLabels{"app.kubernetes.io/name": "synapse-operator"}); err != nil {
			t.Fatal(err)
		}
		logged := 0
		for _, pod := range operator.Items {
			raw, err := cs.CoreV1().Pods(operatorNamespace).GetLogs(pod.Name, &corev1.PodLogOptions{}).DoRaw(c.ctx)
			if err != nil {
				t.Fatal(err)
			}
			logged += len(raw)
			noValue("the log of "+pod.Name, raw)
		}
		if logged == 0 {
			t.Fatalf("the %d operator pods logged nothing", len(operator.Items))
		}
	}
	// quiet fails the test if a value is where a reader of the proxy, its
	// Deployment or its check would see it.
	quiet := func() {
		t.Helper()
		noValue("the SynapseProxy", c.proxy(t))
		noValue("the Deployment", c.deployment(t))
		var jobs batchv1.JobList
		var pods corev1.PodList
		var maps corev1.ConfigMapList
		for _, list := range []client.ObjectList{&jobs, &pods, &maps} {
			if err := c.k8s.List(c.ctx, list, client.InNamespace(proxyNamespace)); err != nil {
				t.Fatal(err)
			}
			noValue(fmt.Sprintf("a %T", list), list)
		}
		if len(jobs.Items) == 0 {
			t.Fatal("there is no check Job to look at")
		}
		quietOutside()
	}

	// An inline site key, and the secret key and the JWT secret from two
	// Secrets.
	captcha := &synapsev1alpha1.ProxyCaptchaSpec{
		Provider:           "hcaptcha",
		SiteKey:            inline,
		SecretKeySecretRef: &synapsev1alpha1.SecretKeyReference{Name: keys.Name, Key: "secret"},
		JWTSecretSecretRef: &synapsev1alpha1.SecretKeyReference{Name: jwt.Name, Key: "jwt"},
	}
	before := c.pods(t)
	c.setSpec(t, func(s *synapsev1alpha1.SynapseProxySpec) { s.Captcha = captcha })
	eventually(t, afterASync, "the pods roll to the captcha", func() string { return c.replaced(before) })
	c.passedCheckJob(t)
	mounted(inline, jwtFirst)
	solves(jwtFirst, inline)
	forged(jwtSecond)
	quiet()

	// A site key from a Secret.
	before = c.pods(t)
	c.setSpec(t, func(s *synapsev1alpha1.SynapseProxySpec) {
		s.Captcha.SiteKey = ""
		s.Captcha.SiteKeySecretRef = &synapsev1alpha1.SecretKeyReference{Name: keys.Name, Key: "site"}
	})
	eventually(t, afterASync, "the pods roll to the site key of the Secret", func() string { return c.replaced(before) })
	mounted(siteKey, jwtFirst)
	solves(jwtFirst, siteKey)
	quiet()

	// A new JWT secret rolls the pods.
	before = c.pods(t)
	if err := c.k8s.Update(c.ctx, jwtSecret(jwtSecond)); err != nil {
		t.Fatal(err)
	}
	eventually(t, afterASync, "the pods roll to the new JWT secret", func() string { return c.replaced(before) })
	mounted(siteKey, jwtSecond)
	solves(jwtSecond, siteKey)
	forged(jwtFirst)
	quiet()

	d := c.deployment(t)
	secret, image, pods := configSecret(d), d.Spec.Template.Spec.Containers[0].Image, c.pods(t)
	refusedAs := func(reason string, says ...string) string {
		t.Helper()
		var cond *metav1.Condition
		eventually(t, afterASync, "ConfigValid is False/"+reason, func() string {
			var why string
			why, cond = c.hasCondition(conditionConfigValid, metav1.ConditionFalse, reason)
			if why != "" {
				return why
			}
			for _, want := range says {
				if !strings.Contains(cond.Message, want) {
					return fmt.Sprintf("the condition says %q, want it to say %q", cond.Message, want)
				}
			}
			return ""
		})
		noValue("the condition", cond)
		return cond.Message
	}
	recovers := func() {
		t.Helper()
		eventually(t, afterASync, "ConfigValid is True again", func() string {
			cond, err := c.condition(conditionConfigValid)
			if err != nil {
				return err.Error()
			}
			if cond == nil || cond.Status != metav1.ConditionTrue || cond.ObservedGeneration != c.proxy(t).Generation {
				return fmt.Sprintf("ConfigValid is %+v", cond)
			}
			return c.ready()
		})
		eventually(t, soon, "the running proxy is as before", func() string { return c.stays(secret, pods, image) })
	}

	// A Secret that is gone, then a JWT secret that is too short. Neither
	// changes anything running, and the Secret as it was recovers.
	if err := c.k8s.Delete(c.ctx, jwtSecret(jwtSecond)); err != nil {
		t.Fatal(err)
	}
	refusedAs("SecretNotFound", jwt.Name)
	c.stayFor(t, 20*time.Second, secret, pods, image)
	c.create(t, jwtSecret(jwtSecond))
	recovers()

	if err := c.k8s.Update(c.ctx, jwtSecret(jwtShort)); err != nil {
		t.Fatal(err)
	}
	msg := refusedAs(reasonInvalidConfig, "jwtSecretSecretRef", "at least 32 characters")
	if strings.Contains(msg, fmt.Sprint(len(jwtShort))) {
		t.Errorf("the refusal gives the length of the JWT secret: %s", msg)
	}
	c.stayFor(t, 20*time.Second, secret, pods, image)
	quiet()
	if err := c.k8s.Update(c.ctx, jwtSecret(jwtSecond)); err != nil {
		t.Fatal(err)
	}
	recovers()

	// spec.captcha owns proxy.captcha.enabled.
	c.setSpec(t, rawConfig(`{"proxy":{"captcha":{"enabled":false}}}`))
	refusedAs(reasonInvalidConfig, "proxy.captcha.enabled")
	c.stayFor(t, 20*time.Second, secret, pods, image)
	quiet()

	// A config Synapse refuses, whose error line repeats what it was given.
	// Giving it a key is how the test puts that key into Synapse's message;
	// the spec then holds it, so only what the operator says is looked at.
	for _, value := range []string{siteKey, secretKey, jwtSecond} {
		c.setSpec(t, rawConfig(`{"ids":{"enforce_block":"`+value+`"},`+verifyURL+`}`))
		refusedAs(reasonCheckFailed, "enforce_block", "[redacted]")
		eventually(t, soon, "the refusal is warned about", func() string { return c.warnedFor(reasonConfigInvalid) })
		quietOutside()
		c.stayFor(t, 5*time.Second, secret, pods, image)
	}

	c.setSpec(t, rawConfig(`{`+verifyURL+`}`))
	recovers()
	solves(jwtSecond, siteKey)
}

// challengedIP is the address the test's challenge tokens are issued to.
const challengedIP = "192.0.2.7"

// challengeToken is a challenge token as Synapse issues one.
func challengeToken(t *testing.T, secret, id string) string {
	t.Helper()
	claims, err := json.Marshal(map[string]any{
		"sub": "captcha:" + challengedIP, "iss": "arxignis-synapse", "aud": "captcha-validation",
		"iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix(), "jti": id,
		"ip_address": challengedIP, "user_agent": "e2e", "captcha_provider": "HCaptcha", "captcha_validated": false,
	})
	if err != nil {
		t.Fatal(err)
	}
	encode := base64.RawURLEncoding.EncodeToString
	signed := encode([]byte(`{"alg":"HS256","typ":"JWT"}`)) + "." + encode(claims)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(signed))
	return signed + "." + encode(mac.Sum(nil))
}
