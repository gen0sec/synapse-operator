package v1alpha1_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/discovery"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	"synapse-operator/api/v1alpha1"
)

// validAgent is the smallest SynapseAgent the API accepts. Every rejection
// case below starts from it and breaks exactly one thing.
func validAgent() *v1alpha1.SynapseAgent {
	return &v1alpha1.SynapseAgent{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("agent-%d", nameSeq.Add(1)),
			Namespace: "default",
		},
		Spec: v1alpha1.SynapseAgentSpec{Image: "example.test/synapse:1.0.0"},
	}
}

func mustCreateAgent(t *testing.T, a *v1alpha1.SynapseAgent) {
	t.Helper()
	if err := k8s.Create(context.Background(), a); err != nil {
		t.Fatalf("create %s: %v", a.Name, err)
	}
	t.Cleanup(func() { _ = k8s.Delete(context.Background(), a) })
}

func TestSynapseAgent_Rejects(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*v1alpha1.SynapseAgent)
		want   string // substring of the API server's message
	}{
		{"egress IDS with the IDS off",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.IDS = &v1alpha1.AgentIDSSpec{Enabled: ptr.To(false), Egress: true}
			},
			"egress needs the IDS on"},
		{"no image",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Image = "" },
			"spec.image"},
		{"a name longer than 48 characters",
			func(a *v1alpha1.SynapseAgent) { a.Name = strings.Repeat("a", 49) },
			"at most 48 characters"},
		{"a name that is not a DNS label",
			func(a *v1alpha1.SynapseAgent) { a.Name = "Bad_Name" },
			"metadata.name"},
		{"a name that starts with a digit",
			func(a *v1alpha1.SynapseAgent) { a.Name = "9-starts-with-a-digit" },
			"DNS-1035"},
		{"a node selector for a Windows node",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.NodeSelector = map[string]string{"kubernetes.io/os": "windows"}
			},
			"agents run on Linux nodes only"},
		{"an unknown log level",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Logging = &v1alpha1.AgentLoggingSpec{Level: "verbose"} },
			"spec.logging.level"},
		{"an unknown EVE output",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Logging = eveLogging(v1alpha1.EveLogSpec{Enabled: true, Output: "syslog"})
			},
			"spec.logging.eve.output"},
		{"an unknown EVE event type",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Logging = eveLogging(v1alpha1.EveLogSpec{Enabled: true, EventTypes: []string{"flow"}})
			},
			"spec.logging.eve.eventTypes"},
		{"an EVE hostPath with stdout",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Logging = eveLogging(v1alpha1.EveLogSpec{Enabled: true, HostPath: "/var/log/x"})
			},
			"hostPath is only for output file"},
		{"a relative EVE hostPath",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Logging = eveLogging(v1alpha1.EveLogSpec{Enabled: true, Output: "file", HostPath: "var/log/x"})
			},
			"hostPath must be an absolute path under /var/log/"},
		{"an EVE hostPath outside /var/log",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Logging = eveLogging(v1alpha1.EveLogSpec{Enabled: true, Output: "file", HostPath: "/etc/synapse"})
			},
			"hostPath must be an absolute path under /var/log/"},
		{"an EVE hostPath with a .. segment",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Logging = eveLogging(v1alpha1.EveLogSpec{Enabled: true, Output: "file", HostPath: "/var/log/../etc"})
			},
			"hostPath must be an absolute path under /var/log/"},
		{"an EVE hostPath that is the bare /var/log/",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Logging = eveLogging(v1alpha1.EveLogSpec{Enabled: true, Output: "file", HostPath: "/var/log/"})
			},
			"hostPath must be an absolute path under /var/log/"},
		{"an EVE hostPath that is a /var/log/. path",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Logging = eveLogging(v1alpha1.EveLogSpec{Enabled: true, Output: "file", HostPath: "/var/log/."})
			},
			"hostPath must be an absolute path under /var/log/"},
		{"an EVE hostPath that is a /var/log// path",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Logging = eveLogging(v1alpha1.EveLogSpec{Enabled: true, Output: "file", HostPath: "/var/log//"})
			},
			"hostPath must be an absolute path under /var/log/"},
		{"an EVE hostPath that is a path with a . segment",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Logging = eveLogging(v1alpha1.EveLogSpec{Enabled: true, Output: "file", HostPath: "/var/log/a/./b"})
			},
			"hostPath must be an absolute path under /var/log/"},
		{"an EVE hostPath that is a path with an empty segment",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Logging = eveLogging(v1alpha1.EveLogSpec{Enabled: true, Output: "file", HostPath: "/var/log/a//b"})
			},
			"hostPath must be an absolute path under /var/log/"},
		{"an EVE hostPath longer than 200 characters",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Logging = eveLogging(v1alpha1.EveLogSpec{Enabled: true, Output: "file", HostPath: "/var/log/" + strings.Repeat("a", 200)})
			},
			"hostPath"},
		{"a baseline learningSeconds below 3600",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.EastWest = baselineSpec(v1alpha1.EdgeBaselineSpec{Enabled: true, LearningSeconds: ptr.To(int64(3599))})
			},
			"learningSeconds"},
		{"a baseline newEdgeTTLSeconds below 60",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.EastWest = baselineSpec(v1alpha1.EdgeBaselineSpec{Enabled: true, NewEdgeTTLSeconds: ptr.To(int64(59))})
			},
			"newEdgeTTLSeconds"},
		{"a baseline newEdgeTTLSeconds above 604800",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.EastWest = baselineSpec(v1alpha1.EdgeBaselineSpec{Enabled: true, NewEdgeTTLSeconds: ptr.To(int64(604801))})
			},
			"newEdgeTTLSeconds"},
		{"a baseline hostPath outside /var/lib",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.EastWest = baselineSpec(v1alpha1.EdgeBaselineSpec{Enabled: true, HostPath: "/etc/x"})
			},
			"hostPath must be an absolute path under /var/lib/"},
		{"a baseline hostPath of /var/lib itself",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.EastWest = baselineSpec(v1alpha1.EdgeBaselineSpec{Enabled: true, HostPath: "/var/lib"})
			},
			"hostPath must be an absolute path under /var/lib/"},
		{"a baseline hostPath with a .. segment",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.EastWest = baselineSpec(v1alpha1.EdgeBaselineSpec{Enabled: true, HostPath: "/var/lib/a/../b"})
			},
			"hostPath must be an absolute path under /var/lib/"},
		{"a baseline hostPath longer than 200 characters",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.EastWest = baselineSpec(v1alpha1.EdgeBaselineSpec{Enabled: true, HostPath: "/var/lib/" + strings.Repeat("a", 200)})
			},
			"hostPath"},
		{"a baseline hostPath with the baseline disabled",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.EastWest = baselineSpec(v1alpha1.EdgeBaselineSpec{Enabled: false, HostPath: "/var/lib/x"})
			},
			"hostPath is only for an enabled baseline"},
		{"an unknown os",
			func(a *v1alpha1.SynapseAgent) { a.Spec.OS = "freebsd" },
			"spec.os"},
		{"a duplicate homeNet entry",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.IDS = &v1alpha1.AgentIDSSpec{HomeNet: []string{"10.0.0.0/8", "10.0.0.0/8"}}
			},
			"Duplicate value"},
		{"an empty capture interface",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Capture = &v1alpha1.AgentCaptureSpec{Interfaces: []string{""}} },
			"spec.capture.interfaces"},
		{"an API key reference without a key",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Platform = &v1alpha1.AgentPlatformSpec{APIKeySecretRef: &v1alpha1.SecretKeyReference{Name: "creds"}}
			},
			"spec.platform.apiKeySecretRef.key"},
		{"policyEdges enabled without identity",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Platform = &v1alpha1.AgentPlatformSpec{PolicyEdges: &v1alpha1.AgentPolicyEdgesSpec{Enabled: ptr.To(true)}}
			},
			"policyEdges.enabled needs identity.enabled: true"},
		{"policyEdges enabled with identity off",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Platform = &v1alpha1.AgentPlatformSpec{
					Identity:    &v1alpha1.AgentIdentitySpec{Enabled: ptr.To(false)},
					PolicyEdges: &v1alpha1.AgentPolicyEdgesSpec{Enabled: ptr.To(true)},
				}
			},
			"policyEdges.enabled needs identity.enabled: true"},
		{"policyEdges enabled with identity present but enabled unset",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Platform = &v1alpha1.AgentPlatformSpec{
					Identity:    &v1alpha1.AgentIdentitySpec{},
					PolicyEdges: &v1alpha1.AgentPolicyEdgesSpec{Enabled: ptr.To(true)},
				}
			},
			"policyEdges.enabled needs identity.enabled: true"},
		{"a rule source with both references",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.IDS = &v1alpha1.AgentIDSSpec{Rules: []v1alpha1.AgentIDSRuleSource{{
					ConfigMapRef: &v1alpha1.ObjectNameReference{Name: "rules"},
					SecretRef:    &v1alpha1.ObjectNameReference{Name: "rules"},
				}}}
			},
			"exactly one of configMapRef and secretRef"},
		{"a rule source with no reference",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.IDS = &v1alpha1.AgentIDSSpec{Rules: []v1alpha1.AgentIDSRuleSource{{Keys: []string{"a.rules"}}}}
			},
			"exactly one of configMapRef and secretRef"},
		{"17 rule sources",
			func(a *v1alpha1.SynapseAgent) {
				var rules []v1alpha1.AgentIDSRuleSource
				for i := 0; i < 17; i++ {
					rules = append(rules, v1alpha1.AgentIDSRuleSource{ConfigMapRef: &v1alpha1.ObjectNameReference{Name: fmt.Sprintf("rules-%d", i)}})
				}
				a.Spec.IDS = &v1alpha1.AgentIDSSpec{Rules: rules}
			},
			"spec.ids.rules"},
		{"a rule source with an empty name",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.IDS = &v1alpha1.AgentIDSSpec{Rules: []v1alpha1.AgentIDSRuleSource{{ConfigMapRef: &v1alpha1.ObjectNameReference{}}}}
			},
			"spec.ids.rules[0].configMapRef.name"},
		{"an unknown cni",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Capture = &v1alpha1.AgentCaptureSpec{CNI: "calico"} },
			"spec.capture.cni"},
		{"an unknown observeMode",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Capture = &v1alpha1.AgentCaptureSpec{ObserveMode: "xdp"} },
			"spec.capture.observeMode"},
		{"an empty observed interface name",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Capture = &v1alpha1.AgentCaptureSpec{ObserveInterfaces: []string{""}}
			},
			"spec.capture.observeInterfaces"},
		{"an uppercase tag",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Tags = []string{"Web"} },
			"spec.tags"},
		{"a tag with a space",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Tags = []string{"a b"} },
			"spec.tags"},
		{"a bare star tag",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Tags = []string{"*"} },
			"spec.tags"},
		{"a double star tag",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Tags = []string{"web**"} },
			"spec.tags"},
		{"a 65-character tag",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Tags = []string{strings.Repeat("a", 65)} },
			"spec.tags"},
		{"a 65-character selector stem",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Tags = []string{strings.Repeat("a", 65) + "*"} },
			"spec.tags"},
		{"65 tags",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Tags = manyTags(65) },
			"spec.tags"},
		{"a duplicate tag",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Tags = []string{"web", "web"} },
			"Duplicate value"},
		{"an invalid exclude tag",
			func(a *v1alpha1.SynapseAgent) { a.Spec.ExcludeTags = []string{"Web"} },
			"spec.excludeTags"},
		{"65 exclude tags",
			func(a *v1alpha1.SynapseAgent) { a.Spec.ExcludeTags = manyTags(65) },
			"spec.excludeTags"},
		{"a snippet without flowByAxon",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Snippet = &v1alpha1.AgentSnippet{} },
			"spec.snippet.flowByAxon"},
		{"a snippet phase with an empty ConfigMap name",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Snippet = snippetOf("", "a.lua") },
			"spec.snippet.flowByAxon.configMapRef.name"},
		{"a snippet phase with no keys",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Snippet = snippetOf("snips") },
			"spec.snippet.flowByAxon.keys"},
		{"17 snippet keys",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Snippet = snippetOf("snips", manyTags(17)...) },
			"spec.snippet.flowByAxon.keys"},
		{"an empty snippet key",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Snippet = snippetOf("snips", "") },
			"spec.snippet.flowByAxon.keys"},
		{"a 254-character snippet key",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Snippet = snippetOf("snips", strings.Repeat("k", 254)) },
			"spec.snippet.flowByAxon.keys"},
		{"a duplicate snippet key",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Snippet = snippetOf("snips", "a.lua", "a.lua") },
			"Duplicate value"},
		{"a negative snippet deadline",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Snippet = snippetWith(func(sn *v1alpha1.AgentSnippet) { sn.DeadlineMs = ptr.To(int64(-1)) })
			},
			"spec.snippet.deadlineMs"},
		{"a negative reload debounce",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Snippet = snippetWith(func(sn *v1alpha1.AgentSnippet) { sn.ReloadDebounceMs = ptr.To(int64(-1)) })
			},
			"spec.snippet.reloadDebounceMs"},
		{"a zero memory limit",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Snippet = snippetWith(func(sn *v1alpha1.AgentSnippet) { sn.MemoryLimitMB = ptr.To(int64(0)) })
			},
			"spec.snippet.memoryLimitMB"},
		{"a negative breaker threshold",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Snippet = snippetWith(func(sn *v1alpha1.AgentSnippet) { sn.BreakerThreshold = ptr.To(int32(-1)) })
			},
			"spec.snippet.breakerThreshold"},
		{"a zero instruction limit",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Snippet = snippetWith(func(sn *v1alpha1.AgentSnippet) { sn.FlowByAxon.InstructionLimit = ptr.To(int64(0)) })
			},
			"spec.snippet.flowByAxon.instructionLimit"},
		{"a negative phase deadline",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Snippet = snippetWith(func(sn *v1alpha1.AgentSnippet) { sn.FlowByAxon.DeadlineMs = ptr.To(int64(-1)) })
			},
			"spec.snippet.flowByAxon.deadlineMs"},
		{"a shared dict with no name",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Snippet = snippetWith(sharedDict("", 1)) },
			"spec.snippet.sharedDicts[0].name"},
		{"a shared dict name with a dot",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Snippet = snippetWith(sharedDict("a.b", 1)) },
			"spec.snippet.sharedDicts[0].name"},
		{"a shared dict name with the reserved prefix",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Snippet = snippetWith(sharedDict("axon_seen", 1)) },
			"axon_"},
		{"a shared dict with no entries",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Snippet = snippetWith(sharedDict("seen", 0)) },
			"spec.snippet.sharedDicts[0].entries"},
		{"a memory limit above the cap",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Snippet = snippetWith(func(sn *v1alpha1.AgentSnippet) { sn.MemoryLimitMB = ptr.To(int64(4097)) })
			},
			"spec.snippet.memoryLimitMB"},
		{"a shared dict above the entries cap",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Snippet = snippetWith(sharedDict("seen", 10000001)) },
			"spec.snippet.sharedDicts[0].entries"},
		{"an empty filter expression",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Snippet = snippetWith(func(sn *v1alpha1.AgentSnippet) { sn.FlowByAxon.Filters = map[string]v1alpha1.FilterExpression{"x": ""} })
			},
			"spec.snippet.flowByAxon.filters"},
		{"a filter expression of 4097 characters",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Snippet = snippetWith(func(sn *v1alpha1.AgentSnippet) {
					sn.FlowByAxon.Filters = map[string]v1alpha1.FilterExpression{"x": v1alpha1.FilterExpression(strings.Repeat("a", 4097))}
				})
			},
			"spec.snippet.flowByAxon.filters"},
		{"65 filters",
			func(a *v1alpha1.SynapseAgent) {
				f := map[string]v1alpha1.FilterExpression{}
				for i := range 65 {
					f[fmt.Sprintf("f%d", i)] = "tcp.dst_port eq 1"
				}
				a.Spec.Snippet = snippetWith(func(sn *v1alpha1.AgentSnippet) { sn.FlowByAxon.Filters = f })
			},
			"spec.snippet.flowByAxon.filters"},
		{"two shared dicts of one name",
			func(a *v1alpha1.SynapseAgent) {
				a.Spec.Snippet = snippetWith(sharedDict("seen", 1), sharedDict("seen", 2))
			},
			"Duplicate value"},
		{"a config that is not an object",
			func(a *v1alpha1.SynapseAgent) { a.Spec.Config = &runtime.RawExtension{Raw: []byte(`"mode: agent"`)} },
			"spec.config"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := validAgent()
			tc.mutate(a)
			err := k8s.Create(context.Background(), a)
			if err == nil {
				_ = k8s.Delete(context.Background(), a)
				t.Fatal("accepted, want it rejected")
			}
			if !apierrors.IsInvalid(err) {
				t.Fatalf("error is not Invalid: %v", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("message does not mention %q:\n%v", tc.want, err)
			}
			// A CEL evaluation error also ends with the rule's message, so a
			// broken rule would otherwise pass as a rejection.
			if strings.Contains(err.Error(), "evaluating rule") {
				t.Errorf("rejected by a CEL evaluation error, not by the rule:\n%v", err)
			}
		})
	}
}

func baselineSpec(b v1alpha1.EdgeBaselineSpec) *v1alpha1.AgentEastWestSpec {
	return &v1alpha1.AgentEastWestSpec{Baseline: &b}
}

func eveLogging(e v1alpha1.EveLogSpec) *v1alpha1.AgentLoggingSpec {
	return &v1alpha1.AgentLoggingSpec{Eve: &e}
}

func manyTags(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("t%d", i)
	}
	return out
}

func otlpSecretHeader(name string) v1alpha1.OTLPHeader {
	return v1alpha1.OTLPHeader{Name: name, ValueFrom: &v1alpha1.OTLPHeaderSource{
		SecretKeyRef: v1alpha1.SecretKeyReference{Name: "otlp", Key: "authorization"},
	}}
}

func withOTLP(endpoint string, headers ...v1alpha1.OTLPHeader) func(*v1alpha1.SynapseAgent) {
	return func(a *v1alpha1.SynapseAgent) {
		a.Spec.Telemetry = &v1alpha1.AgentTelemetrySpec{OTLP: &v1alpha1.AgentOTLPSpec{Endpoint: endpoint, Headers: headers}}
	}
}

func TestSynapseAgent_AcceptsOTLPHeaders(t *testing.T) {
	a := validAgent()
	withOTLP("https://collector.example.test",
		v1alpha1.OTLPHeader{Name: "x-tenant", Value: "blue"},
		otlpSecretHeader("authorization"))(a)
	mustCreateAgent(t, a)

	bare := validAgent()
	withOTLP("https://collector.example.test")(bare)
	mustCreateAgent(t, bare)
}

func TestSynapseAgent_RejectsOTLPHeaders(t *testing.T) {
	const url = "https://collector.example.test"
	both := otlpSecretHeader("authorization")
	both.Value = "Bearer x"
	cases := map[string]struct {
		mutate func(*v1alpha1.SynapseAgent)
		want   string
	}{
		"value and valueFrom": {withOTLP(url, both), "exactly one of value and valueFrom"},
		"neither value nor valueFrom": {withOTLP(url, v1alpha1.OTLPHeader{Name: "authorization"}),
			"exactly one of value and valueFrom"},
		"a name used twice": {withOTLP(url, otlpSecretHeader("authorization"),
			v1alpha1.OTLPHeader{Name: "authorization", Value: "x"}), "header names must be unique"},
		"a name used twice in another case": {withOTLP(url, otlpSecretHeader("authorization"),
			v1alpha1.OTLPHeader{Name: "Authorization", Value: "x"}), "header names must be unique"},
		"headers without an endpoint": {withOTLP("", otlpSecretHeader("authorization")),
			"headers needs endpoint"},
		"an empty name": {withOTLP(url, v1alpha1.OTLPHeader{Value: "x"}), "spec.telemetry.otlp.headers[0].name"},
		"a secretKeyRef without a key": {withOTLP(url, v1alpha1.OTLPHeader{Name: "a", ValueFrom: &v1alpha1.OTLPHeaderSource{
			SecretKeyRef: v1alpha1.SecretKeyReference{Name: "otlp"}}}), "secretKeyRef.key"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			a := validAgent()
			c.mutate(a)
			err := k8s.Create(context.Background(), a)
			if err == nil {
				_ = k8s.Delete(context.Background(), a)
				t.Fatal("accepted")
			}
			if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), c.want) {
				t.Errorf("err = %v, want Invalid with %q", err, c.want)
			}
		})
	}
}

func TestSynapseAgent_AcceptsTags(t *testing.T) {
	a := validAgent()
	a.Spec.Tags = append(manyTags(63), "web-*")
	a.Spec.ExcludeTags = []string{"a", "x_y-9", "prefix-*", strings.Repeat("a", 64), strings.Repeat("b", 64) + "*"}
	mustCreateAgent(t, a)
}

func TestSynapseAgent_AcceptsEgressIDS(t *testing.T) {
	cases := map[string]v1alpha1.AgentIDSSpec{
		"egress with the IDS on by default": {Egress: true},
		"egress with the IDS on":            {Enabled: ptr.To(true), Egress: true},
		"no egress with the IDS off":        {Enabled: ptr.To(false)},
	}
	for name, ids := range cases {
		t.Run(name, func(t *testing.T) {
			a := validAgent()
			a.Spec.IDS = &ids
			mustCreateAgent(t, a)
		})
	}
}

// The Go type always sends enabled, so a missing one needs raw JSON.
func TestSynapseAgent_AcceptsPolicyEdges(t *testing.T) {
	cases := map[string]*v1alpha1.AgentPlatformSpec{
		"enabled with identity enabled": {
			Identity:    &v1alpha1.AgentIdentitySpec{Enabled: ptr.To(true)},
			PolicyEdges: &v1alpha1.AgentPolicyEdgesSpec{Enabled: ptr.To(true)},
		},
		"disabled without identity": {PolicyEdges: &v1alpha1.AgentPolicyEdgesSpec{Enabled: ptr.To(false)}},
		"empty without identity":    {PolicyEdges: &v1alpha1.AgentPolicyEdgesSpec{}},
	}
	for name, platform := range cases {
		t.Run(name, func(t *testing.T) {
			a := validAgent()
			a.Spec.Platform = platform
			mustCreateAgent(t, a)
		})
	}
}

func TestSynapseAgent_RejectsEveWithoutEnabled(t *testing.T) {
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": v1alpha1.GroupVersion.String(),
		"kind":       "SynapseAgent",
		"metadata":   map[string]any{"name": fmt.Sprintf("agent-%d", nameSeq.Add(1)), "namespace": "default"},
		"spec": map[string]any{
			"image":   "example.test/synapse:1.0.0",
			"logging": map[string]any{"eve": map[string]any{"output": "stderr"}},
		},
	}}
	err := k8s.Create(context.Background(), u)
	if err == nil {
		_ = k8s.Delete(context.Background(), u)
		t.Fatal("accepted, want it rejected")
	}
	if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "spec.logging.eve.enabled") {
		t.Errorf("err = %v, want Invalid naming spec.logging.eve.enabled", err)
	}
}

func TestSynapseAgent_EveOutputDefaultsToStdout(t *testing.T) {
	a := validAgent()
	a.Spec.Logging = eveLogging(v1alpha1.EveLogSpec{Enabled: true})
	mustCreateAgent(t, a)
	if got := a.Spec.Logging.Eve.Output; got != "stdout" {
		t.Errorf("eve.output = %q, want the default stdout", got)
	}
}

func TestSynapseAgent_Defaults(t *testing.T) {
	a := validAgent()
	mustCreateAgent(t, a)

	if want := []corev1.Toleration{{Operator: corev1.TolerationOpExists}}; !reflect.DeepEqual(a.Spec.Tolerations, want) {
		t.Errorf("tolerations = %+v, want %+v", a.Spec.Tolerations, want)
	}
	if a.Spec.HostPID != nil {
		t.Errorf("hostPID = %v, want it left unset: the builder defaults it per OS", *a.Spec.HostPID)
	}
	if a.Spec.HostNetwork != nil {
		t.Errorf("hostNetwork = %v, want it left unset: the builder defaults it", *a.Spec.HostNetwork)
	}
	if a.Spec.OS != "linux" {
		t.Errorf("os = %q, want it defaulted to linux", a.Spec.OS)
	}
}

func TestSynapseAgent_ExplicitEmptyTolerationsAreKept(t *testing.T) {
	a := validAgent()
	a.Spec.Tolerations = []corev1.Toleration{}
	mustCreateAgent(t, a)

	var got v1alpha1.SynapseAgent
	if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(a), &got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.Tolerations == nil || len(got.Spec.Tolerations) != 0 {
		t.Errorf("tolerations = %#v, want the explicit empty list kept", got.Spec.Tolerations)
	}
}

func TestSynapseAgent_FullSpecIsAccepted(t *testing.T) {
	maxUnavailable := intstr.FromInt32(2)
	a := validAgent()
	a.Name = strings.Repeat("a", 48) // the longest name allowed
	a.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "registry"}}
	a.Spec.Resources = corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")},
	}
	a.Spec.NodeSelector = map[string]string{"kubernetes.io/os": "linux", "pool": "edge"}
	a.Spec.Tolerations = []corev1.Toleration{{Key: "edge", Operator: corev1.TolerationOpExists}}
	a.Spec.Affinity = &corev1.Affinity{}
	a.Spec.PriorityClassName = "system-node-critical"
	a.Spec.UpdateStrategy = &appsv1.DaemonSetUpdateStrategy{
		Type:          appsv1.RollingUpdateDaemonSetStrategyType,
		RollingUpdate: &appsv1.RollingUpdateDaemonSet{MaxUnavailable: &maxUnavailable},
	}
	a.Spec.HostPID = ptr.To(false)
	a.Spec.HostNetwork = ptr.To(false)
	a.Spec.OS = "linux"
	a.Spec.Logging = &v1alpha1.AgentLoggingSpec{Level: "debug", Eve: &v1alpha1.EveLogSpec{
		Enabled:    true,
		Output:     "file",
		HostPath:   "/var/log/a/b",
		EventTypes: []string{"alert", "stats"},
	}}
	a.Spec.EastWest = baselineSpec(v1alpha1.EdgeBaselineSpec{
		Enabled:           true,
		LearningSeconds:   ptr.To(int64(3600)),
		NewEdgeTTLSeconds: ptr.To(int64(604800)),
		HostPath:          "/var/lib/a/b",
	})
	a.Spec.Platform = &v1alpha1.AgentPlatformSpec{
		APIKeySecretRef: &v1alpha1.SecretKeyReference{Name: "synapse-credentials", Key: "API_KEY"},
		Identity:        &v1alpha1.AgentIdentitySpec{Enabled: ptr.To(true), Cluster: "prod-eu"},
	}
	a.Spec.Capture = &v1alpha1.AgentCaptureSpec{Interfaces: []string{"eth0", "eth1"}}
	a.Spec.IDS = &v1alpha1.AgentIDSSpec{
		Enabled:      ptr.To(true),
		EnforceBlock: ptr.To(false),
		HomeNet:      []string{"10.0.0.0/8", "fd00::/8"},
		Rules: []v1alpha1.AgentIDSRuleSource{
			{ConfigMapRef: &v1alpha1.ObjectNameReference{Name: "local-rules"}, Keys: []string{"web.rules"}},
			{SecretRef: &v1alpha1.ObjectNameReference{Name: "private-rules"}},
		},
	}
	a.Spec.Config = &runtime.RawExtension{Raw: []byte(`{"firewall":{"ids":{"rule_paths":["/rules"]}}}`)}
	mustCreateAgent(t, a)

	if a.Spec.HostPID == nil || *a.Spec.HostPID {
		t.Errorf("hostPID = %v, want the explicit false kept", a.Spec.HostPID)
	}
	if a.Spec.HostNetwork == nil || *a.Spec.HostNetwork {
		t.Errorf("hostNetwork = %v, want the explicit false kept", a.Spec.HostNetwork)
	}
	if eve := a.Spec.Logging.Eve; eve == nil || !eve.Enabled || eve.Output != "file" || eve.HostPath != "/var/log/a/b" || len(eve.EventTypes) != 2 {
		t.Errorf("logging.eve = %+v, want it kept", eve)
	}
	if b := a.Spec.EastWest; b == nil || b.Baseline == nil || !b.Baseline.Enabled || b.Baseline.HostPath != "/var/lib/a/b" ||
		*b.Baseline.LearningSeconds != 3600 || *b.Baseline.NewEdgeTTLSeconds != 604800 {
		t.Errorf("eastWest = %+v, want it kept", b)
	}
	if a.Spec.IDS == nil || len(a.Spec.IDS.HomeNet) != 2 || len(a.Spec.IDS.Rules) != 2 {
		t.Errorf("ids = %+v, want it kept", a.Spec.IDS)
	}
}

// agentCRD reads the generated manifest, which is what ships.
func agentCRD(t *testing.T) map[string]any {
	t.Helper()
	raw, err := os.ReadFile("../../config/crd/bases/synapse.gen0sec.com_synapseagents.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var crd map[string]any
	if err := yaml.Unmarshal(raw, &crd); err != nil {
		t.Fatal(err)
	}
	return crd
}

func agentVersion(t *testing.T) map[string]any {
	t.Helper()
	versions := agentCRD(t)["spec"].(map[string]any)["versions"].([]any)
	if len(versions) != 1 {
		t.Fatalf("%d versions, want 1", len(versions))
	}
	return versions[0].(map[string]any)
}

// Synapse never acts on network.ip_version, so the typed field is gone.
func TestSynapseAgent_CaptureHasNoIPVersion(t *testing.T) {
	spec := agentVersion(t)["schema"].(map[string]any)["openAPIV3Schema"].(map[string]any)["properties"].(map[string]any)["spec"].(map[string]any)
	capture := spec["properties"].(map[string]any)["capture"].(map[string]any)["properties"].(map[string]any)
	if _, ok := capture["ipVersion"]; ok {
		t.Error("spec.capture.ipVersion is in the CRD schema")
	}
	if _, ok := capture["interfaces"]; !ok {
		t.Error("spec.capture.interfaces is missing: the probe is reading the wrong path")
	}
}

func TestSynapseAgent_HasNoScaleSubresource(t *testing.T) {
	sub, _ := agentVersion(t)["subresources"].(map[string]any)
	if _, ok := sub["status"]; !ok {
		t.Error("no status subresource")
	}
	if _, ok := sub["scale"]; ok {
		t.Error("the CRD declares a scale subresource: a DaemonSet has no replica count")
	}

	a := validAgent()
	mustCreateAgent(t, a)
	err := k8s.SubResource("scale").Get(context.Background(), a, &autoscalingv1.Scale{})
	if err == nil || !apierrors.IsNotFound(err) {
		t.Errorf("get scale: %v, want NotFound", err)
	}
}

// Same trap as the proxy's: a wrong JSONPath is an empty column, not an
// error. So check the columns in the manifest and read the table.
func TestSynapseAgent_PrinterColumns(t *testing.T) {
	ctx := context.Background()

	var declared []string
	for _, c := range agentVersion(t)["additionalPrinterColumns"].([]any) {
		declared = append(declared, c.(map[string]any)["name"].(string))
	}
	wantDeclared := []string{"Ready", "Reason", "Nodes", "Ready-Pods", "Updated", "Image", "Config", "Age"}
	if !reflect.DeepEqual(declared, wantDeclared) {
		t.Errorf("printer columns = %v, want %v", declared, wantDeclared)
	}

	a := validAgent()
	a.Namespace = "columns-" + a.Name
	if err := k8s.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: a.Namespace}}); err != nil {
		t.Fatal(err)
	}
	mustCreateAgent(t, a)
	a.Status = v1alpha1.SynapseAgentStatus{
		ConfigHash:             "abc123",
		DesiredNumberScheduled: 5,
		CurrentNumberScheduled: 4,
		UpdatedNumberScheduled: 3,
		NumberReady:            2,
		NumberAvailable:        1,
		NumberMisscheduled:     6,
		Conditions: []metav1.Condition{{
			Type: "Ready", Status: metav1.ConditionTrue, Reason: "Applied",
			LastTransitionTime: metav1.Now(),
		}},
	}
	if err := k8s.Status().Update(ctx, a); err != nil {
		t.Fatalf("status update: %v", err)
	}

	dc, err := discovery.NewDiscoveryClientForConfig(restCfg)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := dc.RESTClient().Get().
		AbsPath("/apis", v1alpha1.GroupVersion.Group, v1alpha1.GroupVersion.Version, "namespaces", a.Namespace, "synapseagents").
		SetHeader("Accept", "application/json;as=Table;v=v1;g=meta.k8s.io").
		Do(ctx).Raw()
	if err != nil {
		t.Fatalf("get table: %v", err)
	}
	var table metav1.Table
	if err := json.Unmarshal(raw, &table); err != nil {
		t.Fatal(err)
	}
	if len(table.Rows) != 1 {
		t.Fatalf("%d rows, want 1", len(table.Rows))
	}

	got := map[string]string{}
	wide := map[string]bool{}
	for i, col := range table.ColumnDefinitions {
		got[col.Name] = fmt.Sprint(table.Rows[0].Cells[i])
		wide[col.Name] = col.Priority != 0
	}
	want := map[string]string{
		"Name":       a.Name,
		"Ready":      "True",
		"Reason":     "Applied",
		"Nodes":      "5",
		"Ready-Pods": "2",
		"Updated":    "3",
		"Image":      "example.test/synapse:1.0.0",
		"Config":     "abc123",
	}
	for name, cell := range want {
		if got[name] != cell {
			t.Errorf("column %s = %q, want %q", name, got[name], cell)
		}
	}
	if _, ok := got["Age"]; !ok {
		t.Error("no Age column")
	}
	for name, isWide := range wide {
		if want := name == "Image" || name == "Config"; isWide != want {
			t.Errorf("column %s: shown only with -o wide = %v, want %v", name, isWide, want)
		}
	}
}

func TestSynapseAgent_AcceptsCaptureObserver(t *testing.T) {
	for _, cni := range []string{"cilium", "bridge", "none"} {
		t.Run("cni "+cni, func(t *testing.T) {
			a := validAgent()
			a.Spec.Capture = &v1alpha1.AgentCaptureSpec{CNI: cni}
			mustCreateAgent(t, a)
		})
	}
	for _, mode := range []string{"tcx", "af_packet"} {
		t.Run("observeMode "+mode, func(t *testing.T) {
			a := validAgent()
			a.Spec.Capture = &v1alpha1.AgentCaptureSpec{ObserveMode: mode, ObservePodVeths: ptr.To(false)}
			mustCreateAgent(t, a)
		})
	}
}

func snippetOf(configMap string, keys ...string) *v1alpha1.AgentSnippet {
	return &v1alpha1.AgentSnippet{FlowByAxon: v1alpha1.SnippetPhase{
		ConfigMapRef: v1alpha1.ObjectNameReference{Name: configMap},
		Keys:         keys,
	}}
}

// snippetWith is a valid agent snippet with every mutation applied.
func snippetWith(mutate ...func(*v1alpha1.AgentSnippet)) *v1alpha1.AgentSnippet {
	sn := snippetOf("snips", "a.lua")
	for _, m := range mutate {
		m(sn)
	}
	return sn
}

func sharedDict(name string, entries int64) func(*v1alpha1.AgentSnippet) {
	return func(sn *v1alpha1.AgentSnippet) {
		sn.SharedDicts = append(sn.SharedDicts, v1alpha1.SharedDict{Name: name, Entries: entries})
	}
}

func TestSynapseAgent_AcceptsSnippetSettings(t *testing.T) {
	a := validAgent()
	a.Spec.Snippet = snippetWith(
		func(sn *v1alpha1.AgentSnippet) {
			sn.Required, sn.HotReload = ptr.To(true), ptr.To(false)
			sn.ReloadDebounceMs, sn.MemoryLimitMB = ptr.To(int64(0)), ptr.To(int64(4096))
			sn.DeadlineMs, sn.BreakerThreshold = ptr.To(int64(0)), ptr.To(int32(0))
			sn.FlowByAxon.InstructionLimit, sn.FlowByAxon.DeadlineMs = ptr.To(int64(1)), ptr.To(int64(0))
			sn.FlowByAxon.AllowBlock = ptr.To(true)
			sn.FlowByAxon.Filters = map[string]v1alpha1.FilterExpression{"scanner": "ids.score ge 50"}
		},
		sharedDict("Watch_list-1", 1), sharedDict("seen", 10000000),
	)
	want := a.Spec.Snippet.DeepCopy()
	mustCreateAgent(t, a)
	var got v1alpha1.SynapseAgent
	if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(a), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Spec.Snippet, want) {
		t.Errorf("spec.snippet did not round-trip:\n got %+v\nwant %+v", got.Spec.Snippet, want)
	}
}

func TestSynapseAgent_AcceptsSnippet(t *testing.T) {
	a := validAgent()
	a.Spec.Snippet = snippetOf("snips", manyTags(15)...)
	a.Spec.Snippet.FlowByAxon.Keys = append(a.Spec.Snippet.FlowByAxon.Keys, strings.Repeat("k", 253))
	mustCreateAgent(t, a)
}
