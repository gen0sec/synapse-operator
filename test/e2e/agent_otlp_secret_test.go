//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// An OTLP header from a Secret reaches the agent's rendered config and nowhere
// a reader of the agent can see it, and a new value rolls the pods. The
// collector's name never resolves, so nothing is exported.
func TestAgentOTLPHeaderFromSecret(t *testing.T) {
	const (
		name     = "otlp-agent"
		endpoint = "http://collector.invalid:4318"
		first    = "dummy-otlp-first"
		second   = "dummy-otlp-second"
	)
	c := newCluster(t)
	c.freshAgentNamespace(t)
	token := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: agentNamespace, Name: "otlp-token"},
		Data:       map[string][]byte{"authorization": []byte("Bearer " + first)},
	}
	c.create(t, token)
	c.newAgent(t, name, func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.Telemetry = &synapsev1alpha1.AgentTelemetrySpec{OTLP: &synapsev1alpha1.AgentOTLPSpec{
			Endpoint: endpoint,
			Headers: []synapsev1alpha1.OTLPHeader{{
				Name: "authorization",
				ValueFrom: &synapsev1alpha1.OTLPHeaderSource{SecretKeyRef: synapsev1alpha1.SecretKeyReference{
					Name: token.Name, Key: "authorization",
				}},
			}},
		}}
	})

	// rendered reports "" when the config the agent runs on exports to the
	// endpoint with the token in its authorization header.
	rendered := func(want string) string {
		s, err := c.secret(agentNamespace, name+"-config")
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
		if got := config.Telemetry.OTLP.Headers["authorization"]; got != "Bearer "+want {
			return fmt.Sprintf("the authorization header is %q, want the one of %s", got, want)
		}
		return ""
	}
	// onNode reports "" when a pod of the template with this hash is on a
	// node. As elsewhere, it need not run: the cluster may refuse the agent's
	// BPF mounts.
	onNode := func(hash string) string {
		var pods corev1.PodList
		if err := c.k8s.List(c.ctx, &pods, client.InNamespace(agentNamespace), client.MatchingLabels{agentLabelKey: name}); err != nil {
			return err.Error()
		}
		for _, p := range pods.Items {
			if p.Annotations[agentRestartHash] == hash && p.Spec.NodeName != "" && p.DeletionTimestamp == nil {
				return ""
			}
		}
		return fmt.Sprintf("none of %d pods is of template %s and on a node", len(pods.Items), hash)
	}
	hidden := func() {
		t.Helper()
		a, err := c.getAgent(name)
		if err != nil {
			t.Fatal(err)
		}
		var events corev1.EventList
		if err := c.k8s.List(c.ctx, &events, client.InNamespace(agentNamespace)); err != nil {
			t.Fatal(err)
		}
		for what, obj := range map[string]any{"the SynapseAgent": a, "an event": events.Items} {
			raw, err := json.Marshal(obj)
			if err != nil {
				t.Fatal(err)
			}
			for _, value := range []string{first, second} {
				if strings.Contains(string(raw), value) {
					t.Errorf("%s holds %s: %s", what, value, raw)
				}
			}
		}
	}

	eventually(t, afterASync, "the config holds the header", func() string { return rendered(first) })
	var hash string
	eventually(t, soon, "the DaemonSet exists", func() string {
		ds, err := c.agentDaemonSet(name)
		if err != nil {
			return err.Error()
		}
		hash = ds.Spec.Template.Annotations[agentRestartHash]
		if hash == "" {
			return "the pod template has no " + agentRestartHash
		}
		return ""
	})
	eventually(t, afterASync, "an agent pod is on the node", func() string { return onNode(hash) })
	hidden()

	token.Data["authorization"] = []byte("Bearer " + second)
	if err := c.k8s.Update(c.ctx, token); err != nil {
		t.Fatal(err)
	}
	var rotated string
	eventually(t, afterASync, "the DaemonSet rolls on the new token", func() string {
		ds, err := c.agentDaemonSet(name)
		if err != nil {
			return err.Error()
		}
		rotated = ds.Spec.Template.Annotations[agentRestartHash]
		if rotated == hash {
			return "the pod template is still of " + hash
		}
		return rendered(second)
	})
	eventually(t, afterASync, "an agent pod with the new token is on the node", func() string { return onNode(rotated) })
	hidden()

	if err := c.k8s.Delete(c.ctx, token); err != nil {
		t.Fatal(err)
	}
	eventually(t, soon, "the missing Secret is reported", func() string {
		return c.agentCondition(name, conditionConfigValid, metav1.ConditionFalse, "SecretNotFound")
	})
	a, err := c.getAgent(name)
	if err != nil {
		t.Fatal(err)
	}
	if msg := meta.FindStatusCondition(a.Status.Conditions, conditionConfigValid).Message; !strings.Contains(msg, token.Name) {
		t.Errorf("the condition says %q, want it to name the Secret %s", msg, token.Name)
	}
	eventually(t, soon, "the missing Secret is warned about", func() string {
		return c.agentEvent(name, corev1.EventTypeWarning, reasonConfigInvalid)
	})
	hidden()
}
