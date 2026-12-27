package controllers

import (
	"os"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

func pod(name, ns string, labels map[string]string, rsOwner string) corev1.Pod {
	p := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: labels},
		Status:     corev1.PodStatus{PodIP: "10.0.0.1"},
	}
	if rsOwner != "" {
		p.OwnerReferences = []metav1.OwnerReference{
			{Kind: "ReplicaSet", Name: rsOwner, Controller: boolPtr(true)},
		}
	}
	return p
}

func TestBuildEdgeDocIngress(t *testing.T) {
	pods := []corev1.Pod{
		pod("api-aaa", "shop", map[string]string{"app": "api"}, "api-7d9f8c6b5"),
		pod("frontend-bbb", "shop", map[string]string{"app": "frontend"}, "frontend-5f4b9c8d2"),
		pod("attacker-ccc", "shop", map[string]string{"app": "attacker"}, "attacker-1a2b3c4d5"),
	}
	// NP on app=api: allow ingress from app=frontend on 8080.
	port := intstr.FromInt(8080)
	nps := []networkingv1.NetworkPolicy{{
		ObjectMeta: metav1.ObjectMeta{Name: "api-allow", Namespace: "shop"},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "frontend"}},
				}},
				Ports: []networkingv1.NetworkPolicyPort{{Port: &port}},
			}},
		},
	}}

	doc, version, count := buildEdgeDoc(nps, pods, nil)
	if count != 1 {
		t.Fatalf("expected 1 edge, got %d\n%s", count, doc)
	}
	if !strings.Contains(doc, "E shop/frontend > shop/api : 8080") {
		t.Errorf("missing frontend->api edge:\n%s", doc)
	}
	if !strings.Contains(doc, "G shop/api") {
		t.Errorf("api should be governed:\n%s", doc)
	}
	// attacker is NOT a declared source -> no attacker edge.
	if strings.Contains(doc, "attacker") {
		t.Errorf("attacker should not appear:\n%s", doc)
	}
	if !strings.HasPrefix(version, "edges-") {
		t.Errorf("bad version: %s", version)
	}

	// Determinism: same input -> same version.
	_, version2, _ := buildEdgeDoc(nps, pods, nil)
	if version != version2 {
		t.Errorf("version not deterministic: %s vs %s", version, version2)
	}
}

func TestBuildEdgeDocNamedPort(t *testing.T) {
	// api exposes a named containerPort `http` -> 8080. The NetworkPolicy allows
	// frontend on the NAMED port `http`. The edge must resolve to :8080, not
	// widen to :* (which would let an attacker on any port slip past).
	apiPod := pod("api-aaa", "shop", map[string]string{"app": "api"}, "api-7d9f8c6b5")
	apiPod.Spec.Containers = []corev1.Container{{
		Name:  "api",
		Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}},
	}}
	pods := []corev1.Pod{
		apiPod,
		pod("frontend-bbb", "shop", map[string]string{"app": "frontend"}, "frontend-5f4b9c8d2"),
	}
	named := intstr.FromString("http")
	nps := []networkingv1.NetworkPolicy{{
		ObjectMeta: metav1.ObjectMeta{Name: "api-allow", Namespace: "shop"},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}},
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "frontend"}},
				}},
				Ports: []networkingv1.NetworkPolicyPort{{Port: &named}},
			}},
		},
	}}
	doc, _, _ := buildEdgeDoc(nps, pods, nil)
	if !strings.Contains(doc, "E shop/frontend > shop/api : 8080") {
		t.Errorf("named port `http` should resolve to :8080:\n%s", doc)
	}
	if strings.Contains(doc, ": *") {
		t.Errorf("named port should NOT widen to any-port:\n%s", doc)
	}
}

func TestBuildEdgeDocEgress(t *testing.T) {
	// frontend has an egress policy: may egress ONLY to api on 8080.
	pods := []corev1.Pod{
		pod("frontend-aaa", "shop", map[string]string{"app": "frontend"}, "frontend-7d9f8c6b5"),
		pod("api-bbb", "shop", map[string]string{"app": "api"}, "api-5f4b9c8d2"),
	}
	port := intstr.FromInt(8080)
	nps := []networkingv1.NetworkPolicy{{
		ObjectMeta: metav1.ObjectMeta{Name: "frontend-egress", Namespace: "shop"},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app": "frontend"}},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
			Egress: []networkingv1.NetworkPolicyEgressRule{{
				To: []networkingv1.NetworkPolicyPeer{{
					PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}},
				}},
				Ports: []networkingv1.NetworkPolicyPort{{Port: &port}},
			}},
		},
	}}
	doc, _, _ := buildEdgeDoc(nps, pods, nil)
	if !strings.Contains(doc, "E shop/frontend > shop/api : 8080") {
		t.Errorf("egress should emit frontend->api edge:\n%s", doc)
	}
	if !strings.Contains(doc, "S shop/frontend") {
		t.Errorf("frontend should be an egress-governed source (S record):\n%s", doc)
	}
	// Egress-only policy with explicit policyTypes:[Egress] must NOT mark
	// frontend as an ingress-governed destination.
	if strings.Contains(doc, "G shop/frontend") {
		t.Errorf("egress-only policy should not govern ingress:\n%s", doc)
	}
}

func TestBuildEdgeDocEgressNamedPort(t *testing.T) {
	// frontend egress -> api on the NAMED port `http`; api exposes http->8080.
	// The egress edge must resolve to :8080 (not widen to :*).
	apiPod := pod("api-bbb", "shop", map[string]string{"app": "api"}, "api-5f4b9c8d2")
	apiPod.Spec.Containers = []corev1.Container{{
		Name:  "api",
		Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 8080}},
	}}
	pods := []corev1.Pod{
		pod("frontend-aaa", "shop", map[string]string{"app": "frontend"}, "frontend-7d9f8c6b5"),
		apiPod,
	}
	named := intstr.FromString("http")
	nps := []networkingv1.NetworkPolicy{{
		ObjectMeta: metav1.ObjectMeta{Name: "frontend-egress", Namespace: "shop"},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app": "frontend"}},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
			Egress: []networkingv1.NetworkPolicyEgressRule{{
				To: []networkingv1.NetworkPolicyPeer{{
					PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}},
				}},
				Ports: []networkingv1.NetworkPolicyPort{{Port: &named}},
			}},
		},
	}}
	doc, _, _ := buildEdgeDoc(nps, pods, nil)
	if !strings.Contains(doc, "E shop/frontend > shop/api : 8080") {
		t.Errorf("egress named port `http` should resolve to :8080:\n%s", doc)
	}
	if strings.Contains(doc, ": *") {
		t.Errorf("egress named port should NOT widen to any-port:\n%s", doc)
	}
}

func TestBuildEdgeDocEmptyFromIsAllowAll(t *testing.T) {
	pods := []corev1.Pod{
		pod("ingress-aaa", "shop", map[string]string{"app": "ingress"}, "ingress-7d9f8c6b5"),
	}
	port := intstr.FromInt(443)
	nps := []networkingv1.NetworkPolicy{{
		ObjectMeta: metav1.ObjectMeta{Name: "ingress-open", Namespace: "shop"},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app": "ingress"}},
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				From:  nil, // allow from all
				Ports: []networkingv1.NetworkPolicyPort{{Port: &port}},
			}},
		},
	}}
	doc, _, _ := buildEdgeDoc(nps, pods, nil)
	if !strings.Contains(doc, "E */* > shop/ingress : 443") {
		t.Errorf("empty-from should emit allow-from-all edge:\n%s", doc)
	}
}

func protoPtr(p corev1.Protocol) *corev1.Protocol { return &p }

// protoFixture is a frontend -> api ingress policy with the given ports.
func protoFixture(ports []networkingv1.NetworkPolicyPort, containerPorts ...corev1.ContainerPort) ([]networkingv1.NetworkPolicy, []corev1.Pod) {
	apiPod := pod("api-aaa", "shop", map[string]string{"app": "api"}, "api-7d9f8c6b5")
	apiPod.Spec.Containers = []corev1.Container{{Name: "api", Ports: containerPorts}}
	pods := []corev1.Pod{
		apiPod,
		pod("frontend-bbb", "shop", map[string]string{"app": "frontend"}, "frontend-5f4b9c8d2"),
	}
	nps := []networkingv1.NetworkPolicy{{
		ObjectMeta: metav1.ObjectMeta{Name: "api-allow", Namespace: "shop"},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}},
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "frontend"}},
				}},
				Ports: ports,
			}},
		},
	}}
	return nps, pods
}

// edgeLinesOf returns the `E` lines of a document, in document order.
func edgeLinesOf(doc string) []string {
	var out []string
	for _, l := range strings.Split(doc, "\n") {
		if strings.HasPrefix(l, "E ") {
			out = append(out, l)
		}
	}
	return out
}

func wantEdgeLines(t *testing.T, doc string, want ...string) {
	t.Helper()
	got := edgeLinesOf(doc)
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("edge lines:\n got  %q\n want %q\n%s", got, want, doc)
	}
	if strings.Contains(doc, "/tcp") {
		t.Errorf("document must never carry /tcp:\n%s", doc)
	}
}

func TestBuildEdgeDocUDPPort(t *testing.T) {
	port := intstr.FromInt(53)
	nps, pods := protoFixture([]networkingv1.NetworkPolicyPort{{Port: &port, Protocol: protoPtr(corev1.ProtocolUDP)}})
	doc, _, count := buildEdgeDoc(nps, pods, nil)
	wantEdgeLines(t, doc, "E shop/frontend > shop/api : 53/udp")
	if count != 1 {
		t.Errorf("count = %d, want 1", count)
	}
	if !strings.Contains(doc, "G shop/api") {
		t.Errorf("api should stay governed:\n%s", doc)
	}
}

func TestBuildEdgeDocTCPAndUDPSamePort(t *testing.T) {
	port := intstr.FromInt(53)
	nps, pods := protoFixture([]networkingv1.NetworkPolicyPort{
		{Port: &port, Protocol: protoPtr(corev1.ProtocolTCP)},
		{Port: &port, Protocol: protoPtr(corev1.ProtocolUDP)},
	})
	doc, _, count := buildEdgeDoc(nps, pods, nil)
	wantEdgeLines(t, doc, "E shop/frontend > shop/api : 53", "E shop/frontend > shop/api : 53/udp")
	if count != 2 {
		t.Errorf("count = %d, want 2", count)
	}
}

func TestBuildEdgeDocSCTPPortEmitsNoEdge(t *testing.T) {
	port := intstr.FromInt(3868)
	nps, pods := protoFixture([]networkingv1.NetworkPolicyPort{{Port: &port, Protocol: protoPtr(corev1.ProtocolSCTP)}})
	doc, _, count := buildEdgeDoc(nps, pods, nil)
	wantEdgeLines(t, doc)
	if count != 0 {
		t.Errorf("count = %d, want 0", count)
	}
	if !strings.Contains(doc, "G shop/api") {
		t.Errorf("governed mark must stay when every port is filtered:\n%s", doc)
	}
}

func TestBuildEdgeDocSCTPEntryDoesNotDropLaterPorts(t *testing.T) {
	sctp, dns, web := intstr.FromInt(3868), intstr.FromInt(53), intstr.FromInt(80)
	nps, pods := protoFixture([]networkingv1.NetworkPolicyPort{
		{Port: &sctp, Protocol: protoPtr(corev1.ProtocolSCTP)},
		{Port: &dns, Protocol: protoPtr(corev1.ProtocolUDP)},
		{Port: &web, Protocol: protoPtr(corev1.ProtocolTCP)},
	})
	doc, _, count := buildEdgeDoc(nps, pods, nil)
	wantEdgeLines(t, doc, "E shop/frontend > shop/api : 53/udp", "E shop/frontend > shop/api : 80")
	if count != 2 {
		t.Errorf("count = %d, want 2", count)
	}
	if strings.Contains(doc, "3868") {
		t.Errorf("the SCTP port must not be declared:\n%s", doc)
	}
}

func TestBuildEdgeDocEndPortWidens(t *testing.T) {
	port, end := intstr.FromInt(8000), int32(8100)
	nps, pods := protoFixture([]networkingv1.NetworkPolicyPort{{Port: &port, EndPort: &end, Protocol: protoPtr(corev1.ProtocolTCP)}})
	doc, _, _ := buildEdgeDoc(nps, pods, nil)
	wantEdgeLines(t, doc, "E shop/frontend > shop/api : *")
}

func TestBuildEdgeDocUDPEndPortWidensUDPOnly(t *testing.T) {
	port, end := intstr.FromInt(5000), int32(5100)
	nps, pods := protoFixture([]networkingv1.NetworkPolicyPort{{Port: &port, EndPort: &end, Protocol: protoPtr(corev1.ProtocolUDP)}})
	doc, _, _ := buildEdgeDoc(nps, pods, nil)
	wantEdgeLines(t, doc, "E shop/frontend > shop/api : */udp")
}

func TestBuildEdgeDocSCTPEndPortEmitsNothing(t *testing.T) {
	port, end := intstr.FromInt(3868), int32(3900)
	nps, pods := protoFixture([]networkingv1.NetworkPolicyPort{{Port: &port, EndPort: &end, Protocol: protoPtr(corev1.ProtocolSCTP)}})
	doc, _, count := buildEdgeDoc(nps, pods, nil)
	wantEdgeLines(t, doc)
	if count != 0 {
		t.Errorf("count = %d, want 0", count)
	}
}

func TestBuildEdgeDocPortWithoutEndPortUnchanged(t *testing.T) {
	tcp, udp := intstr.FromInt(8000), intstr.FromInt(5000)
	nps, pods := protoFixture([]networkingv1.NetworkPolicyPort{
		{Port: &tcp, Protocol: protoPtr(corev1.ProtocolTCP)},
		{Port: &udp, Protocol: protoPtr(corev1.ProtocolUDP)},
	})
	doc, _, _ := buildEdgeDoc(nps, pods, nil)
	wantEdgeLines(t, doc, "E shop/frontend > shop/api : 5000/udp", "E shop/frontend > shop/api : 8000")
}

func TestBuildEdgeDocEmptyPortsAllowBothProtocols(t *testing.T) {
	nps, pods := protoFixture(nil)
	doc, _, _ := buildEdgeDoc(nps, pods, nil)
	wantEdgeLines(t, doc, "E shop/frontend > shop/api : *", "E shop/frontend > shop/api : */udp")
}

func TestBuildEdgeDocProtocolOnlyPort(t *testing.T) {
	nps, pods := protoFixture([]networkingv1.NetworkPolicyPort{{Protocol: protoPtr(corev1.ProtocolUDP)}})
	doc, _, _ := buildEdgeDoc(nps, pods, nil)
	wantEdgeLines(t, doc, "E shop/frontend > shop/api : */udp")

	nps, pods = protoFixture([]networkingv1.NetworkPolicyPort{{Protocol: protoPtr(corev1.ProtocolTCP)}})
	doc, _, _ = buildEdgeDoc(nps, pods, nil)
	wantEdgeLines(t, doc, "E shop/frontend > shop/api : *")
}

func TestBuildEdgeDocNamedPortMatchesProtocol(t *testing.T) {
	named := intstr.FromString("dns")
	nps, pods := protoFixture(
		[]networkingv1.NetworkPolicyPort{{Port: &named, Protocol: protoPtr(corev1.ProtocolUDP)}},
		corev1.ContainerPort{Name: "dns", ContainerPort: 5353, Protocol: corev1.ProtocolTCP},
		corev1.ContainerPort{Name: "dns", ContainerPort: 53, Protocol: corev1.ProtocolUDP},
	)
	doc, _, _ := buildEdgeDoc(nps, pods, nil)
	wantEdgeLines(t, doc, "E shop/frontend > shop/api : 53/udp")

	// A container port with no protocol is TCP.
	nps, pods = protoFixture(
		[]networkingv1.NetworkPolicyPort{{Port: &named}},
		corev1.ContainerPort{Name: "dns", ContainerPort: 5353},
		corev1.ContainerPort{Name: "dns", ContainerPort: 53, Protocol: corev1.ProtocolUDP},
	)
	doc, _, _ = buildEdgeDoc(nps, pods, nil)
	wantEdgeLines(t, doc, "E shop/frontend > shop/api : 5353")
}

func TestBuildEdgeDocNamedUDPPortUnresolvedWidensUDPOnly(t *testing.T) {
	named := intstr.FromString("dns")
	// The only container port named dns is TCP, so the UDP name is unresolved.
	nps, pods := protoFixture(
		[]networkingv1.NetworkPolicyPort{{Port: &named, Protocol: protoPtr(corev1.ProtocolUDP)}},
		corev1.ContainerPort{Name: "dns", ContainerPort: 5353, Protocol: corev1.ProtocolTCP},
	)
	doc, _, _ := buildEdgeDoc(nps, pods, nil)
	wantEdgeLines(t, doc, "E shop/frontend > shop/api : */udp")
}

func TestBuildEdgeDocEgressUDP(t *testing.T) {
	pods := []corev1.Pod{
		pod("frontend-aaa", "shop", map[string]string{"app": "frontend"}, "frontend-7d9f8c6b5"),
		pod("api-bbb", "shop", map[string]string{"app": "api"}, "api-5f4b9c8d2"),
	}
	port := intstr.FromInt(53)
	nps := []networkingv1.NetworkPolicy{{
		ObjectMeta: metav1.ObjectMeta{Name: "frontend-egress", Namespace: "shop"},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app": "frontend"}},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
			Egress: []networkingv1.NetworkPolicyEgressRule{{
				To: []networkingv1.NetworkPolicyPeer{{
					PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}},
				}},
				Ports: []networkingv1.NetworkPolicyPort{{Port: &port, Protocol: protoPtr(corev1.ProtocolUDP)}},
			}},
		},
	}}
	doc, _, _ := buildEdgeDoc(nps, pods, nil)
	wantEdgeLines(t, doc, "E shop/frontend > shop/api : 53/udp")
	if !strings.Contains(doc, "S shop/frontend") {
		t.Errorf("frontend should be egress-governed:\n%s", doc)
	}
}

func TestBuildEdgeDocCarriesUDPCoverageMarker(t *testing.T) {
	// Even with no policies at all, the document says the list covers UDP.
	doc, _, _ := buildEdgeDoc(nil, nil, nil)
	if !strings.Contains("\n"+doc, "\nP udp\n") {
		t.Errorf("document must carry the `P udp` record:\n%s", doc)
	}
	nps, pods := protoFixture(nil)
	doc, _, count := buildEdgeDoc(nps, pods, nil)
	if strings.Count(doc, "P udp\n") != 1 {
		t.Errorf("want exactly one `P udp` record:\n%s", doc)
	}
	if count != 2 {
		t.Errorf("the marker must not count as an edge: count = %d, want 2", count)
	}
}

func TestBuildEdgeDocTCPLinesUnchanged(t *testing.T) {
	p80, p443 := intstr.FromInt(80), intstr.FromInt(443)
	nps, pods := protoFixture([]networkingv1.NetworkPolicyPort{
		{Port: &p80},
		{Port: &p443, Protocol: protoPtr(corev1.ProtocolTCP)},
	})
	doc, _, _ := buildEdgeDoc(nps, pods, nil)
	want := "# NetworkPolicy-derived declared-edge allow-list\n" +
		"E shop/frontend > shop/api : 443\n" +
		"E shop/frontend > shop/api : 80\n" +
		"G shop/api\n" +
		"P udp\n"
	if doc != want {
		t.Errorf("TCP-only document changed:\n got  %q\n want %q", doc, want)
	}
}

func TestBuildEdgeDocGolden(t *testing.T) {
	p80, p53, p443 := intstr.FromInt(80), intstr.FromInt(53), intstr.FromInt(443)
	p3868, named := intstr.FromInt(3868), intstr.FromString("dns")
	cp := []corev1.ContainerPort{{Name: "dns", ContainerPort: 5353, Protocol: corev1.ProtocolUDP}}
	udp, tcp, sctp := protoPtr(corev1.ProtocolUDP), protoPtr(corev1.ProtocolTCP), protoPtr(corev1.ProtocolSCTP)

	mk := func(name string, ports []networkingv1.NetworkPolicyPort, c ...corev1.ContainerPort) string {
		nps, pods := protoFixture(ports, c...)
		nps[0].Name = name
		nps[0].Spec.PodSelector.MatchLabels = map[string]string{"app": "api"}
		doc, _, _ := buildEdgeDoc(nps, pods, nil)
		return "## " + name + "\n" + doc
	}
	got := strings.Join([]string{
		mk("tcp", []networkingv1.NetworkPolicyPort{{Port: &p80}, {Port: &p443, Protocol: tcp}}),
		mk("udp", []networkingv1.NetworkPolicyPort{{Port: &p53, Protocol: udp}}),
		mk("both-one-port", []networkingv1.NetworkPolicyPort{{Port: &p53, Protocol: tcp}, {Port: &p53, Protocol: udp}}),
		mk("empty-ports", nil),
		mk("protocol-only", []networkingv1.NetworkPolicyPort{{Protocol: udp}}),
		mk("named", []networkingv1.NetworkPolicyPort{{Port: &named, Protocol: udp}}, cp...),
		mk("sctp", []networkingv1.NetworkPolicyPort{{Port: &p3868, Protocol: sctp}}),
	}, "")
	if strings.Contains(got, "/tcp") {
		t.Errorf("golden output must never contain /tcp:\n%s", got)
	}
	wantBytes, err := os.ReadFile("testdata/policy-edges-proto.golden.txt")
	if err != nil {
		t.Fatal(err)
	}
	if got != string(wantBytes) {
		t.Errorf("golden mismatch\n got:\n%s\n want:\n%s", got, wantBytes)
	}
}
