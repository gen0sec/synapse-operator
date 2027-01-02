//go:build e2e

package e2e

import (
	"bytes"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// What Synapse 0.8.11 changed for the operator: the routes check knows the
// certificates of the proxy, the PROXY protocol is trusted only from
// trusted sources, and a client address header is read only when named.

const (
	tlsHost      = "tls0811.e2e.test"
	missingHost  = "missingcert0811.e2e.test"
	pbHost       = "peer0811.e2e.test"
	headerClient = "198.51.100.7"
	proxyClient  = "203.0.113.9"

	conditionRoutesValid = "RoutesValid"
	reasonRoutesChecked  = "RoutesChecked"
)

// startRoutedProxy makes the namespaces, one back-end, the class and a proxy
// with the given spec, so that the proxy serves Ingresses.
func (c *cluster) startRoutedProxy(t *testing.T, change func(*synapsev1alpha1.SynapseProxySpec)) {
	t.Helper()
	eventually(t, soon, "the operator is available", c.operatorAvailable)
	c.clear(t)
	c.create(t,
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: proxyNamespace}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: appsNamespace}},
	)
	c.create(t, c.backend("shop")...)
	group, scope, ns := synapsev1alpha1.GroupVersion.Group, networkingv1.IngressClassParametersReferenceScopeNamespace, proxyNamespace
	c.create(t, &networkingv1.IngressClass{
		ObjectMeta: metav1.ObjectMeta{Name: className},
		Spec: networkingv1.IngressClassSpec{
			Controller: controllerName,
			Parameters: &networkingv1.IngressClassParametersReference{APIGroup: &group, Kind: "SynapseProxy", Name: proxyKey.Name, Scope: &scope, Namespace: &ns},
		},
	})
	p := &synapsev1alpha1.SynapseProxy{
		ObjectMeta: metav1.ObjectMeta{Namespace: proxyKey.Namespace, Name: proxyKey.Name},
		Spec: synapsev1alpha1.SynapseProxySpec{
			Image:   c.synapseImage,
			Service: &synapsev1alpha1.ProxyServiceSpec{Type: corev1.ServiceTypeLoadBalancer},
			Listeners: []synapsev1alpha1.Listener{
				{Name: "http", Port: 80, Protocol: "HTTP"},
				{Name: "https", Port: 443, Protocol: "TLS"},
			},
		},
	}
	if change != nil {
		change(&p.Spec)
	}
	c.create(t, p)
}

// tlsIngress routes host to the back-end over HTTPS with the certificate in
// the Secret it names, which is made only when made is true.
func (c *cluster) tlsIngress(t *testing.T, name, host string, made bool) (*networkingv1.Ingress, []byte) {
	t.Helper()
	certPEM, keyPEM, der := certificate(t, host)
	if made {
		c.create(t, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: appsNamespace, Name: name + "-tls"},
			Type:       corev1.SecretTypeTLS,
			Data:       map[string][]byte{corev1.TLSCertKey: certPEM, corev1.TLSPrivateKeyKey: keyPEM},
		})
	}
	ing := ingress(name, className, host, "shop")
	ing.Spec.TLS = []networkingv1.IngressTLS{{Hosts: []string{host}, SecretName: name + "-tls"}}
	return ing, der
}

func (c *cluster) routesText(t *testing.T) string {
	t.Helper()
	var routes corev1.ConfigMap
	if err := c.k8s.Get(c.ctx, types.NamespacedName{Namespace: proxyNamespace, Name: routesConfigMap}, &routes); err != nil {
		t.Fatal(err)
	}
	return routes.Data[routesKey]
}

// routesCheckPassed is "" once a check Job of the routes has succeeded: the
// Job runs synapse --check-config against the candidate routes and stub
// files for the certificates the proxy has.
func (c *cluster) routesCheckPassed() string {
	jobs, err := c.checkJobs()
	if err != nil {
		return err.Error()
	}
	for _, j := range jobs {
		if j.Labels["synapse.gen0sec.com/part"] == "routes-check" && j.Status.Succeeded > 0 {
			return ""
		}
	}
	return "no routes check Job has succeeded"
}

// routesVerdictPassed reports "" when status.routesCheck says Passed and
// RoutesValid is True.
func (c *cluster) routesVerdictPassed() string {
	p, err := c.getProxy()
	if err != nil {
		return err.Error()
	}
	if rc := p.Status.RoutesCheck; rc == nil || rc.Result != synapsev1alpha1.ConfigCheckPassed {
		return fmt.Sprintf("status.routesCheck is %+v, want result Passed", rc)
	}
	reason, _ := c.hasCondition(conditionRoutesValid, metav1.ConditionTrue, reasonRoutesChecked)
	return reason
}

func TestSynapse0811RoutesCheckCertificates(t *testing.T) {
	c := newCluster(t)
	step := func(name string, run func(t *testing.T)) {
		t.Helper()
		if !t.Run(name, run) {
			t.FailNow()
		}
	}
	var der []byte

	step("a TLS Ingress passes the routes check and is served", func(t *testing.T) {
		c.startRoutedProxy(t, func(s *synapsev1alpha1.SynapseProxySpec) {
			s.ConfigCheck = &synapsev1alpha1.ConfigCheckSpec{Routes: true}
		})
		// The first routes of a proxy go out unchecked, so the TLS Ingress
		// comes as a second change, once a first route is live.
		c.create(t, ingress("first", className, "first0811.e2e.test", "shop"))
		eventually(t, afterASync, "the proxy becomes ready", c.ready)
		eventually(t, afterASync, "the first route is served", func() string { return c.routed("http", "first0811.e2e.test", "shop") })
		var ing *networkingv1.Ingress
		ing, der = c.tlsIngress(t, "good", tlsHost, true)
		c.create(t, ing)
		eventually(t, afterASync, "a routes check Job succeeds", c.routesCheckPassed)
		eventually(t, afterASync, "the TLS host is served", func() string { return c.routed("https", tlsHost, "shop") })
		eventually(t, afterASync, "the verdict is Passed and the routes are valid", c.routesVerdictPassed)
		// A reconcile that read the proxy before the verdict was written
		// used to clear it a moment later.
		time.Sleep(30 * time.Second)
		if reason := c.routesVerdictPassed(); reason != "" {
			t.Errorf("the verdict did not hold after 30s: %s", reason)
		}

		if c.warnedFor(reasonCheckFailed) == "" {
			t.Errorf("the check refused routes that name only certificates the proxy has")
		}
		if file := c.routesText(t); !strings.Contains(file, tlsHost) || !strings.Contains(file, "terminate") {
			t.Errorf("the routes do not terminate TLS for %s:\n%s", tlsHost, file)
		}
		a, err := c.get("https", tlsHost)
		if err != nil || !bytes.Equal(a.served, der) {
			t.Errorf("https://%s presents another certificate than its Secret's (%v)", tlsHost, err)
		}
	})

	step("a route for a certificate the proxy does not have is held back", func(t *testing.T) {
		before := c.routesText(t)
		ing, _ := c.tlsIngress(t, "missing", missingHost, false)
		c.create(t, ing)
		eventually(t, afterASync, "the routes are refused", func() string {
			if reason, _ := c.hasCondition(conditionRoutesValid, metav1.ConditionFalse, reasonCheckFailed); reason != "" {
				return reason
			}
			return c.warnedFor(reasonCheckFailed)
		})
		stayed := func() string {
			if file := c.routesText(t); file != before {
				return "the routes in use changed to:\n" + file
			}
			return ""
		}
		if reason := stayed(); reason != "" {
			t.Error(reason)
		}
		if reason := c.routed("https", tlsHost, "shop"); reason != "" {
			t.Errorf("the host that was served is not served after a refused change: %s", reason)
		}
		eventually(t, afterASync, "the refused Ingress is warned", func() string {
			evs, err := c.eventsOn(appsNamespace, "missing", reasonChangeRefused)
			if err != nil {
				return err.Error()
			}
			if len(evs) == 0 {
				return "no Warning event " + reasonChangeRefused + " on the Ingress"
			}
			return ""
		})
		for _, served := range []string{"good", "first"} {
			if evs, err := c.eventsOn(appsNamespace, served, reasonChangeRefused); err != nil || len(evs) != 0 {
				t.Errorf("the Ingress %s was not part of the change, and has %d %s events (%v)", served, len(evs), reasonChangeRefused, err)
			}
		}
	})
}

// peerAddress is the address the proxy sees the test's connections come
// from: with no trusted proxy, the address the back-end is sent is that of
// the peer. host is a host the proxy routes to the shop back-end.
func (c *cluster) peerAddress(t *testing.T, host string) string {
	t.Helper()
	var peer string
	same := 0
	eventually(t, afterASync, "the back-end is sent one steady peer address", func() string {
		a, err := c.get("http", host)
		if err != nil {
			return err.Error()
		}
		if a.status != http.StatusOK || a.backend != "shop" {
			return fmt.Sprintf("answered %d from %q", a.status, a.backend)
		}
		seen := a.header.Get("X-Seen-Forwarded-For")
		if seen == "" || strings.ContainsAny(seen, "|, ") {
			return fmt.Sprintf("X-Forwarded-For is %q, want one address", seen)
		}
		if seen != peer {
			peer, same = seen, 0
		}
		if same++; same < 5 {
			return fmt.Sprintf("the peer %s was seen %d times of 5", peer, same)
		}
		return ""
	})
	return peer
}

// seenForwarded is X-Forwarded-For, as the back-end saw it, of a request
// that went behind a balancer with the header, or with headers.
func (c *cluster) seenForwarded(header []byte, headers http.Header) (string, error) {
	var a answer
	var err error
	if header != nil {
		a, err = c.getBehindBalancer("http", pbHost, header)
	} else {
		a, err = c.requestWith(http.MethodGet, "http", pbHost, "/", headers)
	}
	if err != nil {
		return "", err
	}
	if a.status != http.StatusOK || a.backend != "shop" {
		return "", fmt.Errorf("answered %d from %q", a.status, a.backend)
	}
	return a.header.Get("X-Seen-Forwarded-For"), nil
}

func (c *cluster) applySpec(t *testing.T, change func(*synapsev1alpha1.SynapseProxySpec)) {
	t.Helper()
	before := c.deployment(t)
	oldConfig, oldPods := configSecret(before), c.pods(t)
	c.edit(t, change)
	eventually(t, afterASync, "the change is rolled out", func() string { return c.rolledOut(oldConfig, oldPods) })
}

func TestSynapse0811ProxyProtocolTrust(t *testing.T) {
	c := newCluster(t)
	c.startRoutedProxy(t, nil)
	ing := ingress("peer", className, pbHost, "shop")
	c.create(t, ing)
	eventually(t, afterASync, "the proxy becomes ready", c.ready)
	peer := c.peerAddress(t, pbHost)
	t.Logf("the proxy sees the peer %s", peer)

	t.Run("enabled with no trusted source, the header is not believed", func(t *testing.T) {
		c.applySpec(t, func(s *synapsev1alpha1.SynapseProxySpec) {
			s.ProxyProtocol = &synapsev1alpha1.ProxyProtocolSpec{Enabled: true, TimeoutMs: ptrTo(int32(2000))}
		})
		eventually(t, soon, "the proxy says its PROXY protocol trusts no one", func() string {
			reason, _ := c.hasCondition("ProxyProtocolTrusted", metav1.ConditionFalse, "NoTrustedSources")
			return reason
		})
		// Synapse refuses a PROXY header from a peer that is not a trusted
		// source: the connection is not served as the client of the header.
		answered := func() (answer, error) { return c.getBehindBalancer("http", pbHost, proxyV2(80)) }
		eventually(t, afterASync, "a connection with a PROXY header is refused or served as the peer", func() string {
			a, err := answered()
			switch {
			case err != nil:
				return ""
			case a.status == http.StatusOK && strings.Contains(a.header.Get("X-Seen-Forwarded-For"), proxyClient):
				return fmt.Sprintf("the back-end is sent %q: the PROXY header of an untrusted peer was believed", a.header.Get("X-Seen-Forwarded-For"))
			case a.status == http.StatusOK && a.header.Get("X-Seen-Forwarded-For") != peer:
				return fmt.Sprintf("the back-end is sent %q, want the peer %s", a.header.Get("X-Seen-Forwarded-For"), peer)
			}
			return ""
		})
		a, err := answered()
		t.Logf("a PROXY header from an untrusted peer: status %d, error %v", a.status, err)
		if err == nil && a.status == http.StatusOK && strings.Contains(a.header.Get("X-Seen-Forwarded-For"), proxyClient) {
			t.Errorf("the PROXY header of an untrusted peer was believed")
		}
		// A connection without the header is still the peer's.
		if got, err := c.seenForwarded(nil, nil); err != nil || got != peer {
			t.Errorf("a plain connection is sent %q (%v), want the peer %s", got, err, peer)
		}
	})

	t.Run("with the peer a trusted source, the header is believed", func(t *testing.T) {
		c.applySpec(t, func(s *synapsev1alpha1.SynapseProxySpec) {
			s.ProxyProtocol.TrustedSources = []string{peer + "/32"}
		})
		eventually(t, soon, "the proxy no longer says it trusts no one", func() string {
			p, err := c.condition("ProxyProtocolTrusted")
			if err != nil {
				return err.Error()
			}
			if p != nil {
				return fmt.Sprintf("ProxyProtocolTrusted is %s/%s", p.Status, p.Reason)
			}
			return ""
		})
		eventually(t, afterASync, "the back-end is sent the address of the PROXY header", func() string {
			got, err := c.seenForwarded(proxyV2(80), nil)
			switch {
			case err != nil:
				return err.Error()
			case got != proxyClient:
				return fmt.Sprintf("the back-end is sent %q, want %s", got, proxyClient)
			}
			return ""
		})
	})
}

// seenInLog reports whether a pod of the proxy logged an access with the
// client address ip. The log of a pod that is gone goes with it.
func (c *cluster) seenInLog(t *testing.T, ip string) bool {
	t.Helper()
	return c.proxyLogged(t, regexp.MustCompile(`src_ip[^0-9]{1,8}`+regexp.QuoteMeta(ip)+`\b`))
}

// proxyLogged reports whether the log of a pod of the proxy matches.
func (c *cluster) proxyLogged(t *testing.T, want *regexp.Regexp) bool {
	t.Helper()
	cfg, err := clientcmd.BuildConfigFromFlags("", os.Getenv("E2E_KUBECONFIG"))
	if err != nil {
		t.Fatal(err)
	}
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var pods corev1.PodList
	if err := c.k8s.List(c.ctx, &pods, client.InNamespace(proxyNamespace), client.MatchingLabels{proxyLabel: proxyKey.Name}); err != nil {
		t.Fatal(err)
	}
	for _, p := range pods.Items {
		raw, err := cs.CoreV1().Pods(proxyNamespace).GetLogs(p.Name, &corev1.PodLogOptions{Container: "synapse"}).DoRaw(c.ctx)
		if err == nil && want.Match(raw) {
			return true
		}
	}
	return false
}

// loggedAs sends a request with X-Real-IP and reports "" when the access log
// names client as its source, and, with absent, not headerClient.
func (c *cluster) loggedAs(t *testing.T, client string) string {
	t.Helper()
	if _, err := c.seenForwarded(nil, http.Header{"X-Real-Ip": {headerClient}}); err != nil {
		return err.Error()
	}
	if !c.seenInLog(t, client) {
		return "the access log has no request from " + client
	}
	return ""
}

func TestSynapse0811ClientIPHeader(t *testing.T) {
	c := newCluster(t)
	c.startRoutedProxy(t, logLevel("info"))
	c.create(t, ingress("peer", className, pbHost, "shop"))
	eventually(t, afterASync, "the proxy becomes ready", c.ready)
	peer := c.peerAddress(t, pbHost)
	t.Logf("the proxy sees the peer %s", peer)

	t.Run("without clientIPHeader the header is ignored", func(t *testing.T) {
		c.applySpec(t, func(s *synapsev1alpha1.SynapseProxySpec) { s.TrustedProxies = []string{peer + "/32"} })
		eventually(t, afterASync, "the access log names the peer", func() string { return c.loggedAs(t, peer) })
		if c.seenInLog(t, headerClient) {
			t.Errorf("the access log names %s, the X-Real-IP of a proxy that does not read it", headerClient)
		}
	})

	t.Run("with clientIPHeader from a trusted proxy the header is the client", func(t *testing.T) {
		c.applySpec(t, func(s *synapsev1alpha1.SynapseProxySpec) { s.ClientIPHeader = "X-Real-IP" })
		eventually(t, afterASync, "the access log names the header's address", func() string { return c.loggedAs(t, headerClient) })
	})

	t.Run("from a peer that is not trusted the header is ignored", func(t *testing.T) {
		c.applySpec(t, func(s *synapsev1alpha1.SynapseProxySpec) { s.TrustedProxies = []string{"192.0.2.0/24"} })
		eventually(t, afterASync, "the access log names the peer", func() string { return c.loggedAs(t, peer) })
		if c.seenInLog(t, headerClient) {
			t.Errorf("the access log names %s, the X-Real-IP of a peer that is not trusted", headerClient)
		}
	})
}
