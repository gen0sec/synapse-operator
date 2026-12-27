//go:build e2e

package e2e

import (
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	sinkNamespace   = "e2e-sink"
	policyNamespace = "e2e-edgepol"
	apiKeySecret    = "synapse-operator-api"
)

// edgeCase is one governed workload: a pod, and the NetworkPolicy that lets
// the client reach it on ports. want is the port tokens of its edge lines.
type edgeCase struct {
	name       string
	ports      []networkingv1.NetworkPolicyPort
	containers []corev1.ContainerPort
	want       []string
}

func npPort(proto corev1.Protocol, port intstr.IntOrString, end *int32) networkingv1.NetworkPolicyPort {
	p := networkingv1.NetworkPolicyPort{Protocol: ptrTo(proto), Port: ptrTo(port)}
	p.EndPort = end
	return p
}

var edgeCases = []edgeCase{
	{name: "tcp-port", ports: []networkingv1.NetworkPolicyPort{
		npPort(corev1.ProtocolTCP, intstr.FromInt32(8443), nil)}, want: []string{"8443"}},
	{name: "tcp-default-protocol", ports: []networkingv1.NetworkPolicyPort{
		{Port: ptrTo(intstr.FromInt32(8080))}}, want: []string{"8080"}},
	{name: "udp-port", ports: []networkingv1.NetworkPolicyPort{
		npPort(corev1.ProtocolUDP, intstr.FromInt32(5353), nil)}, want: []string{"5353/udp"}},
	{name: "tcp-and-udp-same-port", ports: []networkingv1.NetworkPolicyPort{
		npPort(corev1.ProtocolTCP, intstr.FromInt32(53), nil),
		npPort(corev1.ProtocolUDP, intstr.FromInt32(53), nil)}, want: []string{"53", "53/udp"}},
	{name: "sctp-port", ports: []networkingv1.NetworkPolicyPort{
		npPort(corev1.ProtocolSCTP, intstr.FromInt32(7000), nil)}, want: nil},
	{name: "sctp-beside-tcp", ports: []networkingv1.NetworkPolicyPort{
		npPort(corev1.ProtocolSCTP, intstr.FromInt32(7000), nil),
		npPort(corev1.ProtocolTCP, intstr.FromInt32(7001), nil)}, want: []string{"7001"}},
	{name: "empty-ports", ports: nil, want: []string{"*", "*/udp"}},
	{name: "named-udp-port", ports: []networkingv1.NetworkPolicyPort{
		npPort(corev1.ProtocolUDP, intstr.FromString("dns"), nil)},
		containers: []corev1.ContainerPort{{Name: "dns", ContainerPort: 5300, Protocol: corev1.ProtocolUDP}},
		want:       []string{"5300/udp"}},
	{name: "named-port-of-other-protocol", ports: []networkingv1.NetworkPolicyPort{
		npPort(corev1.ProtocolTCP, intstr.FromString("dns"), nil)},
		containers: []corev1.ContainerPort{{Name: "dns", ContainerPort: 5300, Protocol: corev1.ProtocolUDP}},
		want:       []string{"*"}},
	{name: "tcp-end-port", ports: []networkingv1.NetworkPolicyPort{
		npPort(corev1.ProtocolTCP, intstr.FromInt32(8000), ptrTo(int32(9000)))}, want: []string{"*"}},
	{name: "udp-end-port", ports: []networkingv1.NetworkPolicyPort{
		npPort(corev1.ProtocolUDP, intstr.FromInt32(8000), ptrTo(int32(9000)))}, want: []string{"*/udp"}},
}

// The edge producer uploads the declared-edge document with the protocol of
// every port: a TCP port bare, a UDP port as N/udp, and a `P udp` line.
// The upload goes to a sink in the cluster, which keeps what it was sent.
func TestEdgeProducerUploadsProtocolLines(t *testing.T) {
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

	producers := client.ObjectKey{Namespace: operatorNamespace, Name: producersDeployment}
	var original []string
	t.Cleanup(func() {
		for _, ns := range []string{sinkNamespace, policyNamespace} {
			_ = c.k8s.Delete(c.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})
		}
		_ = c.k8s.Delete(c.ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: operatorNamespace, Name: apiKeySecret}})
		if original != nil {
			c.setProducerArgs(t, producers, original)
			c.producersAvailable(t, producers)
		}
	})
	for _, ns := range []string{sinkNamespace, policyNamespace} {
		if err := c.k8s.Delete(c.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); client.IgnoreNotFound(err) != nil {
			t.Fatal(err)
		}
	}
	eventually(t, teardown, "what an earlier run left is removed", func() string {
		for _, ns := range []string{sinkNamespace, policyNamespace} {
			if err := c.k8s.Get(c.ctx, client.ObjectKey{Name: ns}, &corev1.Namespace{}); !apierrors.IsNotFound(err) {
				return ns + " is still there"
			}
		}
		return ""
	})

	// The sink: the test backend, which keeps a PUT to /policy-edges/upload.
	c.create(t, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: sinkNamespace}})
	sink := c.backend("sink")
	for _, o := range sink {
		o.SetNamespace(sinkNamespace)
	}
	c.create(t, sink...)

	// The governed workloads and their policies, before the producer starts,
	// so that its first upload already holds them.
	c.create(t, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: policyNamespace}})
	c.create(t, c.edgePod("client", nil))
	for _, tc := range edgeCases {
		c.create(t, c.edgePod(tc.name, tc.containers), &networkingv1.NetworkPolicy{
			ObjectMeta: metav1.ObjectMeta{Namespace: policyNamespace, Name: tc.name},
			Spec: networkingv1.NetworkPolicySpec{
				PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"app": tc.name}},
				Ingress: []networkingv1.NetworkPolicyIngressRule{{
					From: []networkingv1.NetworkPolicyPeer{{
						PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "client"}},
					}},
					Ports: tc.ports,
				}},
			},
		})
	}

	// The producers upload to the sink, with a key.
	var d appsv1.Deployment
	if err := c.k8s.Get(c.ctx, producers, &d); err != nil {
		t.Fatal(err)
	}
	original = append([]string(nil), d.Spec.Template.Spec.Containers[0].Args...)
	eventually(t, soon, "the sink answers", func() string {
		if _, err := cs.CoreV1().Services(sinkNamespace).ProxyGet("http", "sink", "80", "captured", nil).DoRaw(c.ctx); err != nil {
			return err.Error()
		}
		return ""
	})
	c.create(t, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: operatorNamespace, Name: apiKeySecret},
		StringData: map[string]string{"api-key": "e2e-key"},
	})
	args := make([]string, 0, len(original))
	for _, a := range original {
		if strings.HasPrefix(a, "--download-api-url=") {
			a = "--download-api-url=http://sink." + sinkNamespace + ".svc.cluster.local"
		}
		args = append(args, a)
	}
	c.setProducerArgs(t, producers, args)

	var doc string
	eventually(t, soon, "the edge document is uploaded", func() string {
		raw, err := cs.CoreV1().Services(sinkNamespace).ProxyGet("http", "sink", "80", "captured", nil).DoRaw(c.ctx)
		if err != nil {
			return err.Error()
		}
		doc = string(raw)
		for _, tc := range edgeCases {
			if !strings.Contains(doc, "G "+policyNamespace+"/"+tc.name+"\n") {
				return "the document does not govern " + tc.name + " yet"
			}
		}
		return ""
	})
	t.Logf("uploaded document:\n%s", doc)

	for _, tc := range edgeCases {
		t.Run(tc.name, func(t *testing.T) {
			dst := policyNamespace + "/" + tc.name
			prefix := fmt.Sprintf("E %s/client > %s : ", policyNamespace, dst)
			var got []string
			for _, l := range strings.Split(doc, "\n") {
				if strings.HasPrefix(l, prefix) {
					got = append(got, strings.TrimPrefix(l, prefix))
				}
			}
			want := append([]string(nil), tc.want...)
			sort.Strings(got)
			sort.Strings(want)
			if strings.Join(got, ",") != strings.Join(want, ",") {
				t.Errorf("port tokens of %s: got %q, want %q", tc.name, got, want)
			}
		})
	}

	t.Run("document says it covers udp", func(t *testing.T) {
		count := 0
		for _, l := range strings.Split(doc, "\n") {
			if l == "P udp" {
				count++
			}
		}
		if count != 1 {
			t.Errorf("%d `P udp` lines, want 1", count)
		}
	})
	t.Run("document never carries a tcp suffix", func(t *testing.T) {
		for _, l := range strings.Split(doc, "\n") {
			if strings.HasPrefix(l, "E ") && strings.HasSuffix(l, "/tcp") {
				t.Errorf("a /tcp token: %s", l)
			}
		}
	})
}

// edgePod is a pod of the app of its name, in the namespace of the policies.
func (c *cluster) edgePod(name string, ports []corev1.ContainerPort) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: policyNamespace, Name: name, Labels: map[string]string{"app": name}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name: "app", Image: c.backendImage, ImagePullPolicy: corev1.PullIfNotPresent, Ports: ports,
		}}},
	}
}

func (c *cluster) setProducerArgs(t *testing.T, key client.ObjectKey, args []string) {
	t.Helper()
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var d appsv1.Deployment
		if err := c.k8s.Get(c.ctx, key, &d); err != nil {
			return err
		}
		d.Spec.Template.Spec.Containers[0].Args = args
		return c.k8s.Update(c.ctx, &d)
	})
	if err != nil {
		t.Errorf("set the producers' args: %v", err)
	}
}

func (c *cluster) producersAvailable(t *testing.T, key client.ObjectKey) {
	t.Helper()
	eventually(t, soon, "the producers Deployment is rolled out", func() string {
		var d appsv1.Deployment
		if err := c.k8s.Get(c.ctx, key, &d); err != nil {
			return err.Error()
		}
		if d.Status.ObservedGeneration != d.Generation || d.Status.UpdatedReplicas != d.Status.Replicas || d.Status.Replicas != 1 || d.Status.AvailableReplicas != 1 {
			return fmt.Sprintf("the Deployment is at %+v", d.Status)
		}
		return ""
	})
}
