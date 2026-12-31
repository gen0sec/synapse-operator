package controllers

import (
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"testing"

	corev1 "k8s.io/api/core/v1"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// The pins hold what an operator upgrade must not change: a pod template that
// differs rolls the pods, and a check key or Job that differs checks the
// config again.

// The pins have their own flag: regenerating another golden must not rewrite
// them.
var updatePins = flag.Bool("update-pins", false, "rewrite the files under testdata/pins from the current output")

func wantPin(t *testing.T, name string, got []byte) {
	t.Helper()
	path := filepath.Join("testdata", "pins", name)
	if *updatePins {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (run with -update-pins to create it)", err)
	}
	if string(got) != string(want) {
		t.Errorf("output differs from %s\n--- got ---\n%s--- want ---\n%s", path, got, want)
	}
}

func wantJSONPin(t *testing.T, name string, v any) {
	t.Helper()
	got, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	wantPin(t, name, append(got, '\n'))
}

func wantCheckPin(t *testing.T, name string, in checkInput) {
	t.Helper()
	job, _ := buildCheckJob(in)
	wantJSONPin(t, name, map[string]any{"key": in.Key(), "job": job})
}

func TestPin_ProxyPodTemplate(t *testing.T) {
	d := buildProxyDeployment(edgeProxy(), "edge-config-0123456789")
	wantJSONPin(t, "proxy-pod-template.json", d.Spec.Template)
}

func TestPin_ProxyConfigCheck(t *testing.T) {
	wantCheckPin(t, "proxy-check.json", proxyCheckInput(edgeProxy(), "edge-config-0123456789", "0123456789abcdef", "",
		synapsev1alpha1.ConfigCheckIfPossible, nil))
}

func TestPin_ProxyRoutesCheck(t *testing.T) {
	wantCheckPin(t, "proxy-routes-check.json", routesCheckInput(edgeProxy(), "edge-config-0123456789", "",
		synapsev1alpha1.ConfigCheckIfPossible, routesCandidate{
			Upstreams: "upstreams: {}\n",
			Sticky:    true,
			CertNames: []string{"example.test.crt", "example.test.key"},
		}))
}

func TestPin_ProxyTenantPagesCheck(t *testing.T) {
	ts := &tenantSet{
		Namespace: "apps", Name: "tenant", ID: "apps-tenant", Hash: "fedcba9876543210",
		Set: &responsePageSet{
			Sets: []responsePageSetDef{{Name: "apps-tenant", Pages: []responsePageDef{
				{Name: "deny", Text: "page.set.apps-tenant.deny.txt"},
			}}},
			Files: map[string][]byte{"page.set.apps-tenant.deny.txt": []byte("denied")},
		},
	}
	in := &tenantInputs{secretName: "edge-config-0123456789"}
	wantCheckPin(t, "proxy-tenant-check.json", (&tenantStep{proxy: edgeProxy()}).checkInput(ts, in))
}

func pinAgentCheck(t *testing.T, name string, a *synapsev1alpha1.SynapseAgent, secrets map[string]string) {
	t.Helper()
	cfg, err := RenderAgentConfig(AgentConfigInput{Agent: a, OTLPSecrets: secrets})
	if err != nil {
		t.Fatal(err)
	}
	wantPin(t, name+"-config.yaml", cfg.YAML)
	wantCheckPin(t, name+"-check.json", agentCheckInput(a, cfg.RestartHash, "", synapsev1alpha1.ConfigCheckIfPossible,
		map[string][]byte{agentConfigKey: cfg.YAML}))
}

// With no user volumes the key hashes three nil slices.
func TestPin_AgentCheck(t *testing.T) {
	pinAgentCheck(t, "agent-plain", nodeAgent(), nil)
}

func TestPin_AgentCheckWithVolumesAndOTLP(t *testing.T) {
	a := nodeAgent(withVolumes(
		[]corev1.Volume{rulesConfigMapVolume("rules"), {Name: "run", VolumeSource: corev1.VolumeSource{
			HostPath: &corev1.HostPathVolumeSource{Path: "/run/synapse"},
		}}},
		[]corev1.VolumeMount{
			{Name: "rules", MountPath: "/etc/synapse/rules"},
			{Name: "run", MountPath: "/run/synapse"},
		}))
	a.Spec.Telemetry = &synapsev1alpha1.AgentTelemetrySpec{OTLP: &synapsev1alpha1.OTLPSpec{
		Endpoint: "https://collector.example.test",
		Headers: []synapsev1alpha1.OTLPHeader{
			{Name: "X-Team", Value: "edge"},
			{Name: "Authorization", ValueFrom: &synapsev1alpha1.OTLPHeaderSource{
				SecretKeyRef: synapsev1alpha1.SecretKeyReference{Name: "otlp-auth", Key: "authorization"},
			}},
		},
	}}
	pinAgentCheck(t, "agent", a, map[string]string{"Authorization": "Bearer example\n"})
}
