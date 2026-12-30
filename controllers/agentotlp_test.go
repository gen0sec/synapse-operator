package controllers

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

const otlpURL = "https://collector.example.test"

func secretHeader(name, secret string) synapsev1alpha1.OTLPHeader {
	return synapsev1alpha1.OTLPHeader{Name: name, ValueFrom: &synapsev1alpha1.OTLPHeaderSource{
		SecretKeyRef: synapsev1alpha1.SecretKeyReference{Name: secret, Key: "authorization"},
	}}
}

func withOTLP(headers ...synapsev1alpha1.OTLPHeader) func(*synapsev1alpha1.SynapseAgentSpec) {
	return func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.Telemetry = &synapsev1alpha1.AgentTelemetrySpec{
			OTLP: &synapsev1alpha1.AgentOTLPSpec{Endpoint: otlpURL, Headers: headers},
		}
	}
}

func TestRenderAgentConfig_OTLP(t *testing.T) {
	typed := withOTLP(synapsev1alpha1.OTLPHeader{Name: "x-tenant", Value: "blue"}, secretHeader("authorization", "otlp"))
	in := func(token string, mutate ...func(*synapsev1alpha1.SynapseAgentSpec)) AgentConfigInput {
		return AgentConfigInput{Agent: agentForConfig(mutate...), OTLPSecrets: map[string]string{"authorization": token}}
	}

	t.Run("endpoint and headers are rendered", func(t *testing.T) {
		tree := agentTree(t, in("Bearer t-1\n", typed, agentRawConfig(`{"telemetry": {"enabled": false}}`)))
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
			_, err := RenderAgentConfig(in("Bearer t-1", typed, agentRawConfig(raw)))
			if err == nil || !strings.Contains(err.Error(), "spec.config.telemetry.otlp") ||
				!strings.Contains(err.Error(), "spec.telemetry.otlp") {
				t.Errorf("%s: err = %v", raw, err)
			}
		}
	})

	t.Run("spec.config.telemetry.otlp passes without the typed field", func(t *testing.T) {
		tree := agentTree(t, in("", agentRawConfig(`{"telemetry": {"otlp": {"endpoint": "http://other.example.test"}}}`)))
		wantAt(t, tree, "telemetry.otlp.endpoint", "http://other.example.test")
	})

	t.Run("a value that cannot be sent is refused and not repeated", func(t *testing.T) {
		for name, token := range map[string]string{
			"empty": "", "whitespace": " \n", "two lines": "secretpart\nX-Other: 1", "control character": "secretpart\x00",
		} {
			_, err := RenderAgentConfig(in(token, typed))
			const field = "spec.telemetry.otlp.headers[1].valueFrom.secretKeyRef"
			if err == nil || !strings.Contains(err.Error(), field) {
				t.Errorf("%s: err = %v, want it to name %s", name, err, field)
			} else if strings.Contains(err.Error(), "secretpart") {
				t.Errorf("%s: err repeats the value: %v", name, err)
			}
		}
		_, err := RenderAgentConfig(in("", withOTLP(synapsev1alpha1.OTLPHeader{Name: "a", Value: "secretpart\nb"})))
		if err == nil || !strings.Contains(err.Error(), "spec.telemetry.otlp.headers[0].value") {
			t.Errorf("literal: err = %v", err)
		} else if strings.Contains(err.Error(), "secretpart") {
			t.Errorf("literal: err repeats the value: %v", err)
		}
	})

	t.Run("a new token is a new restart hash", func(t *testing.T) {
		a, b := renderAgentOK(t, in("Bearer t-1", typed)), renderAgentOK(t, in("Bearer t-2", typed))
		if a.Hash == b.Hash || a.RestartHash == b.RestartHash {
			t.Errorf("hashes did not change: %s %s", a.Hash, a.RestartHash)
		}
	})
}

func (e *agentEnv) otlpToken(value string) {
	e.t.Helper()
	e.create(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: "otlp"},
		Data: map[string][]byte{"authorization": []byte(value)}})
}

func TestAgent_OTLPHeaderFromSecret(t *testing.T) {
	e := newAgentEnv(t)
	e.otlpToken("Bearer t-1\n")
	a := e.running(withOTLP(secretHeader("authorization", "otlp")))

	wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
	if !strings.Contains(e.config(), "authorization: Bearer t-1\n") {
		t.Fatalf("the config lacks the header:\n%s", e.config())
	}
	before := e.daemonSet().Spec.Template.Annotations[agentRestartHashAnnotation]

	var s corev1.Secret
	e.get("otlp", &s)
	change(t, e.k8s, &s, func() { s.Data["authorization"] = []byte("Bearer t-2") })
	e.reconcile(a)

	if !strings.Contains(e.config(), "Bearer t-2") {
		t.Errorf("the config kept the old token:\n%s", e.config())
	}
	if after := e.daemonSet().Spec.Template.Annotations[agentRestartHashAnnotation]; after == before {
		t.Error("the pods do not roll")
	}
}

func TestAgent_MissingOTLPHeaderSecret(t *testing.T) {
	for name, tc := range map[string]struct {
		data   map[string][]byte
		reason string
		want   string
	}{
		"no Secret": {nil, ReasonSecretNotFound, `"otlp"`},
		"no key":    {map[string][]byte{"other": []byte("x")}, ReasonSecretKeyNotFound, `"authorization"`},
		"empty key": {map[string][]byte{"authorization": nil}, ReasonSecretKeyNotFound, `"authorization"`},
	} {
		t.Run(name, func(t *testing.T) {
			e := newAgentEnv(t)
			if tc.data != nil {
				e.create(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: "otlp"}, Data: tc.data})
			}
			a := e.agent(withOTLP(synapsev1alpha1.OTLPHeader{Name: "a", Value: "b"}, secretHeader("authorization", "otlp")))
			e.reconcile(a)

			c := wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionFalse, tc.reason)
			if !strings.Contains(c.Message, tc.want) ||
				!strings.Contains(c.Message, "spec.telemetry.otlp.headers[1].valueFrom.secretKeyRef") {
				t.Errorf("message: %s", c.Message)
			}
			wantAgentCondition(t, a, ConditionReady, metav1.ConditionFalse, ReasonConfigInvalid)
			e.wantNothingApplied()
			if !strings.Contains(e.events(), ReasonConfigInvalid) {
				t.Error("no event")
			}
		})
	}
}

// What Synapse says about a refused config may quote the config.
func TestAgent_RefusedCheckDoesNotRepeatAHeader(t *testing.T) {
	e := newAgentEnv(t)
	e.otlpToken("Bearer t-1\n")
	a := e.running(withOTLP(synapsev1alpha1.OTLPHeader{Name: "x-key", Value: "literal-9"}, secretHeader("authorization", "otlp")))
	events := e.withChecker(real)

	e.level(a, "debug")
	e.reconcile(a)
	job := e.onlyCheckJob()
	e.reconcile(a)
	e.ran(job, 1, "error: telemetry: bad headers Bearer t-1 and literal-9\n")
	e.reconcile(a)

	c := wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionFalse, ReasonCheckConfigFailed)
	said := []string{c.Message}
	for _, cond := range a.Status.Conditions {
		said = append(said, cond.Message)
	}
	for len(events.Events) > 0 {
		said = append(said, <-events.Events)
	}
	all := strings.Join(said, "\n")
	if !strings.Contains(all, "bad headers [redacted] and [redacted]") {
		t.Errorf("want the values redacted, have:\n%s", all)
	}
	if strings.Contains(all, "t-1") || strings.Contains(all, "literal-9") {
		t.Errorf("a header value is repeated:\n%s", all)
	}
}
