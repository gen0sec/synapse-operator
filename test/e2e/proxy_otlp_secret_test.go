//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// OTLP header values from a Secret reach the config the proxy mounts and the
// collector, and nothing a reader of the proxy can see. A new value rolls the
// pods. A missing Secret or key, a refused config and telemetry.otlp in
// spec.config leave the running proxy as it is.
func TestProxyOTLPHeaderFromSecret(t *testing.T) {
	// No value can be part of an object's name, so a match is a leak.
	const (
		first     = "Bearer E2e_OTLP_First_Token"
		second    = "Bearer E2e_OTLP_Second_Token"
		third     = "Bearer E2e_OTLP_Third_Token"
		literal   = "E2e_Literal_Dataset"
		collector = "collector"
		secretKey = "authorization"
	)
	endpoint := "http://" + collector + "." + appsNamespace + ".svc.cluster.local:80"
	c := newCluster(t)
	restConfig, err := clientcmd.BuildConfigFromFlags("", env(t, "E2E_KUBECONFIG"))
	if err != nil {
		t.Fatal(err)
	}
	cs, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		t.Fatal(err)
	}

	eventually(t, soon, "the operator is available", c.operatorAvailable)
	c.clear(t)
	c.create(t, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: proxyNamespace}})
	c.create(t, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: appsNamespace}})
	c.create(t, c.backend(collector)...)
	token := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: proxyNamespace, Name: "otlp-token"},
		// A file's line break is not part of the header.
		Data: map[string][]byte{secretKey: []byte(first + "\n")},
	}
	c.create(t, token)
	c.create(t, &synapsev1alpha1.SynapseProxy{
		ObjectMeta: metav1.ObjectMeta{Namespace: proxyKey.Namespace, Name: proxyKey.Name},
		Spec: synapsev1alpha1.SynapseProxySpec{
			Image:     c.synapseImage,
			Listeners: []synapsev1alpha1.Listener{{Name: "http", Port: 80, Protocol: "HTTP"}},
			Telemetry: &synapsev1alpha1.ProxyTelemetrySpec{OTLP: &synapsev1alpha1.OTLPSpec{
				Endpoint: endpoint,
				Headers: []synapsev1alpha1.OTLPHeader{
					{Name: secretKey, ValueFrom: &synapsev1alpha1.OTLPHeaderSource{
						SecretKeyRef: synapsev1alpha1.SecretKeyReference{Name: token.Name, Key: secretKey},
					}},
					{Name: "x-e2e-dataset", Value: literal},
				},
			}},
		},
	})

	// mounted reports "" when the config the Deployment mounts exports to the
	// collector with these headers.
	mounted := func(token string) string {
		d, err := c.getDeployment()
		if err != nil {
			return err.Error()
		}
		s, err := c.secret(proxyNamespace, configSecret(d))
		if err != nil {
			return err.Error()
		}
		var config struct {
			Telemetry struct {
				OTLP struct {
					Endpoint string            `json:"endpoint"`
					Headers  map[string]string `json:"headers"`
				} `json:"otlp"`
			} `json:"telemetry"`
		}
		if err := yaml.Unmarshal(s.Data["config.yaml"], &config); err != nil {
			return err.Error()
		}
		if got := config.Telemetry.OTLP.Endpoint; got != endpoint {
			return fmt.Sprintf("telemetry.otlp.endpoint is %q", got)
		}
		want := map[string]string{secretKey: token, "x-e2e-dataset": literal}
		if got := config.Telemetry.OTLP.Headers; !maps.Equal(got, want) {
			return fmt.Sprintf("telemetry.otlp.headers are %v, want %v", got, want)
		}
		return ""
	}
	// sent reports "" when the last push the collector got has the headers.
	sent := func(token string) string {
		body, err := cs.CoreV1().Services(appsNamespace).ProxyGet("http", collector, "80", "/otlp-headers", nil).DoRaw(c.ctx)
		if err != nil {
			return err.Error()
		}
		var got http.Header
		if err := json.Unmarshal(body, &got); err != nil {
			return err.Error()
		}
		if got.Get(secretKey) != token || got.Get("x-e2e-dataset") != literal {
			return fmt.Sprintf("the last push had the headers %v, want the token %q", got, token)
		}
		return ""
	}
	// hidden fails the test when a token is in the proxy, its events, its
	// Deployment, a check Job or its pod's spec, or the operator's log. With
	// statusOnly the proxy's spec is left out: a step there writes a token in
	// spec.config.
	hidden := func(statusOnly bool) {
		t.Helper()
		p := c.proxy(t)
		var shown any = p
		if statusOnly {
			shown = p.Status
		}
		var events corev1.EventList
		if err := c.k8s.List(c.ctx, &events, client.InNamespace(proxyNamespace)); err != nil {
			t.Fatal(err)
		}
		seen := map[string]any{"the SynapseProxy": shown, "an event": events.Items, "the Deployment": c.deployment(t)}
		jobs := c.checkJobsNow(t)
		if len(jobs) == 0 {
			t.Fatal("the proxy has no check Job to look at")
		}
		for _, j := range jobs {
			seen["the check Job "+j.Name] = j
		}
		var pods corev1.PodList
		if err := c.k8s.List(c.ctx, &pods, client.InNamespace(proxyNamespace)); err != nil {
			t.Fatal(err)
		}
		for _, pod := range pods.Items {
			// Not the status: a check pod's holds Synapse's own output,
			// unfiltered.
			seen["the pod "+pod.Name] = []any{pod.ObjectMeta, pod.Spec}
		}
		if err := c.k8s.List(c.ctx, &pods, client.InNamespace(operatorNamespace)); err != nil {
			t.Fatal(err)
		}
		var logs strings.Builder
		for _, pod := range pods.Items {
			for _, container := range pod.Spec.Containers {
				raw, err := cs.CoreV1().Pods(operatorNamespace).GetLogs(pod.Name, &corev1.PodLogOptions{Container: container.Name}).DoRaw(c.ctx)
				if err != nil {
					t.Fatal(err)
				}
				logs.Write(raw)
			}
		}
		if !strings.Contains(strings.ToLower(logs.String()), "synapseproxy") {
			t.Fatalf("the operator's log says nothing of SynapseProxy: %q", logs.String())
		}
		seen["the operator's log"] = logs.String()
		for what, obj := range seen {
			raw, err := json.Marshal(obj)
			if err != nil {
				t.Fatal(err)
			}
			for _, value := range []string{first, second, third} {
				// Without the scheme, so that a part of a value is found too.
				if strings.Contains(string(raw), strings.TrimPrefix(value, "Bearer ")) {
					t.Errorf("%s holds %s: %s", what, value, raw)
				}
			}
		}
	}
	setToken := func(data map[string][]byte) {
		t.Helper()
		token.Data = data
		if err := c.k8s.Update(c.ctx, token); err != nil {
			t.Fatal(err)
		}
	}
	// running is what the proxy runs now, for stayFor.
	running := func() (string, string) {
		d := c.deployment(t)
		return configSecret(d), d.Spec.Template.Spec.Containers[0].Image
	}
	// rotatedTo waits for the pods to run a new config with the token.
	rotatedTo := func(value, what string) {
		t.Helper()
		before, pods := c.deployment(t), c.pods(t)
		setToken(map[string][]byte{secretKey: []byte(value)})
		// Well before anything else would reconcile the proxy: the change of
		// the Secret has to do it.
		eventually(t, soon, what, func() string { return mounted(value) })
		eventually(t, afterASync, "the pods roll", func() string { return c.rolledOut(configSecret(before), pods) })
	}

	eventually(t, afterASync, "the proxy becomes ready", c.ready)
	if reason := mounted(first); reason != "" {
		t.Fatal(reason)
	}
	c.passedCheckJob(t)
	if cond, err := c.condition(conditionConfigValid); err != nil || cond == nil || cond.Status != metav1.ConditionTrue {
		t.Errorf("ConfigValid is %+v (%v), want True", cond, err)
	}
	// Synapse pushes its metrics once a minute.
	eventually(t, 3*time.Minute, "the collector gets the headers", func() string { return sent(first) })
	hidden(false)

	rotatedTo(second, "the config holds the new token")
	eventually(t, 3*time.Minute, "the collector gets the new token", func() string { return sent(second) })
	hidden(false)

	// A Secret or a key that is gone holds the proxy as it is.
	held := func(reason string) {
		t.Helper()
		var cond *metav1.Condition
		eventually(t, soon, reason+" is reported", func() string {
			var why string
			why, cond = c.hasCondition(conditionConfigValid, metav1.ConditionFalse, reason)
			return why
		})
		if !strings.Contains(cond.Message, token.Name) {
			t.Errorf("the condition says %q, want it to name the Secret %s", cond.Message, token.Name)
		}
		eventually(t, soon, reason+" is warned about", func() string { return c.warnedFor(reasonConfigInvalid) })
	}
	secret, image := running()
	pods := c.pods(t)
	recovered := func() string {
		cond, err := c.condition(conditionConfigValid)
		if err != nil || cond == nil || cond.Status != metav1.ConditionTrue {
			return fmt.Sprintf("ConfigValid is %+v (%v)", cond, err)
		}
		return c.stays(secret, pods, image)
	}

	if err := c.k8s.Delete(c.ctx, token); err != nil {
		t.Fatal(err)
	}
	held("SecretNotFound")
	c.stayFor(t, 20*time.Second, secret, pods, image)
	if _, err := c.secret(proxyNamespace, secret); err != nil {
		t.Errorf("the running config Secret %s is gone: %v", secret, err)
	}
	hidden(false)
	token.ResourceVersion, token.UID = "", ""
	c.create(t, token)
	eventually(t, soon, "the restored Secret is accepted", recovered)

	setToken(map[string][]byte{"other": []byte(third)})
	held("SecretKeyNotFound")
	c.stayFor(t, 20*time.Second, secret, pods, image)
	hidden(false)
	rotatedTo(third, "the restored key is applied")

	// Synapse quotes the value it refuses. The token is that value here, so
	// what the operator passes on has to drop it.
	secret, image = running()
	pods = c.pods(t)
	c.setSpec(t, rawConfig(`{"ids":{"enforce_block":"`+third+`"}}`))
	var cond *metav1.Condition
	eventually(t, soon, "the refusal is reported", func() string {
		var reason string
		reason, cond = c.hasCondition(conditionConfigValid, metav1.ConditionFalse, reasonCheckFailed)
		return reason
	})
	for _, want := range []string{"enforce_block", "[redacted]"} {
		if !strings.Contains(cond.Message, want) {
			t.Errorf("the refusal says %q, want it to say %q", cond.Message, want)
		}
	}
	eventually(t, soon, "the refusal is warned about", func() string { return c.warnedFor(reasonConfigInvalid) })
	c.stayFor(t, 20*time.Second, secret, pods, image)
	hidden(true)

	// telemetry.otlp belongs to the typed field.
	c.setSpec(t, rawConfig(`{"telemetry":{"otlp":{"endpoint":"http://elsewhere.invalid:4318"}}}`))
	eventually(t, soon, "telemetry.otlp in spec.config is refused", func() string {
		var reason string
		reason, cond = c.hasCondition(conditionConfigValid, metav1.ConditionFalse, reasonInvalidConfig)
		return reason
	})
	if !strings.Contains(cond.Message, "telemetry.otlp") {
		t.Errorf("the refusal says %q, want it to name telemetry.otlp", cond.Message)
	}
	c.stayFor(t, 20*time.Second, secret, pods, image)
	if reason := mounted(third); reason != "" {
		t.Errorf("a refused spec changed the config: %s", reason)
	}
	hidden(false)
}
