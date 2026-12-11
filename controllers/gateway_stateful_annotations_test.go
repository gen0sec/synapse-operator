package controllers

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// statefulWorld reconciles a SynapseProxy whose Gateway has a listener for
// each host, in front of the given routes and Secrets. Each namespace a
// route is in has the Service "app".
func statefulWorld(t *testing.T, hosts []string, objs ...client.Object) (*SynapseRouteReconciler, *synapsev1alpha1.SynapseProxy, *record.FakeRecorder) {
	t.Helper()
	return statefulWorldOf(t, testProxy("edge", "edge"), hosts, objs...)
}

func statefulWorldOf(t *testing.T, proxy *synapsev1alpha1.SynapseProxy, hosts []string, objs ...client.Object) (*SynapseRouteReconciler, *synapsev1alpha1.SynapseProxy, *record.FakeRecorder) {
	t.Helper()
	events := record.NewFakeRecorder(128)
	r, proxy := statefulWorldRecording(t, proxy, hosts, events, objs...)
	return r, proxy, events
}

// statefulWorldRecording is statefulWorldOf with the recorder of the caller.
func statefulWorldRecording(t *testing.T, proxy *synapsev1alpha1.SynapseProxy, hosts []string, events record.EventRecorder, objs ...client.Object) (*SynapseRouteReconciler, *synapsev1alpha1.SynapseProxy) {
	t.Helper()
	var listeners []gwv1.Listener
	for i, h := range hosts {
		listeners = append(listeners, httpListener("l"+string(rune('a'+i)), 80, h))
	}
	gw := gateway("edge", "web", listeners...)
	gc := gwClass("edge", "edge", "edge")
	all := []client.Object{proxy, &gc, &gw}
	for _, ns := range []string{"aaa", "apps", "other", "edge"} {
		all = append(all, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})
		{
			svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "app"}}
			svc.Spec.ClusterIP = "10.0.0.1"
			all = append(all, svc)
		}
	}
	all = append(all, objs...)
	r := &SynapseRouteReconciler{
		Client: fake.NewClientBuilder().WithScheme(proxyTestScheme(t)).WithObjects(all...).
			WithStatusSubresource(&gwv1.GatewayClass{}, &gwv1.Gateway{}, &gwv1.HTTPRoute{}).Build(),
		ClusterDomain: "cluster.local", GatewayAPI: true, Recorder: events,
	}
	mustReconcileRoutes(t, r, proxy)
	return r, proxy
}

// tenantRoute is annotatedRoute in the namespace ns.
func tenantRoute(ns, name, host string, kv ...string) *gwv1.HTTPRoute {
	rt := annotatedRoute(name, host, false, kv...)
	rt.Namespace = ns
	return &rt
}

const httpsKey = synKey + "backend-protocol"

func TestProxyGateway_UpstreamCAIsResolvedAndWritten(t *testing.T) {
	ca := testCAPEM(t, "backend")
	for _, key := range []string{synKey + "upstream-tls-ca", nginxPrefix + "proxy-ssl-secret"} {
		t.Run(key, func(t *testing.T) {
			rt := tenantRoute("apps", "r", "a.example.com", httpsKey, "HTTPS", key, "ca")
			r, proxy, events := statefulWorld(t, []string{"a.example.com"}, rt, caSecret("apps", "ca", ca))
			got := onlyRoute(t, parseV2(t, upstreamsOf(t, r, proxy)), "a.example.com")
			if got.UpstreamTLS == nil || got.UpstreamTLS.CA != "/etc/synapse/upstreams/"+caKeyOf(ca) {
				t.Fatalf("upstream_tls is %+v, want the CA file %s", got.UpstreamTLS, caKeyOf(ca))
			}
			if got.UpstreamTLS.SNI != "app.apps.svc.cluster.local" {
				t.Errorf("sni is %q: the CA must not drop what the Service gives", got.UpstreamTLS.SNI)
			}
			if cm := routesConfigMap(t, r, proxy); cm.Data[caKeyOf(ca)] != ca {
				t.Errorf("CA file is not projected: keys %v", caKeys(cm))
			}
			if ev := eventsOf(events, "UpstreamCAUnusable"); len(ev) != 0 {
				t.Errorf("unexpected events %q", ev)
			}
		})
	}
}

// A tenant's HTTPRoute may name no Secret of another namespace, and a Secret
// it does not have in its own is not found in another's.
func TestProxyGateway_UpstreamCAOfAnotherNamespaceIsRefused(t *testing.T) {
	ca := testCAPEM(t, "tenant-a")
	for name, ref := range map[string]string{"explicit": "apps/ca", "by name": "ca"} {
		t.Run(name, func(t *testing.T) {
			rt := tenantRoute("other", "r", "b.example.com", httpsKey, "HTTPS", synKey+"upstream-tls-ca", ref)
			r, proxy, events := statefulWorld(t, []string{"b.example.com"}, rt, caSecret("apps", "ca", ca))
			got := onlyRoute(t, parseV2(t, upstreamsOf(t, r, proxy)), "b.example.com")
			if got.UpstreamTLS != nil && got.UpstreamTLS.CA != "" {
				t.Errorf("route of namespace other got the CA of namespace apps: %+v", got.UpstreamTLS)
			}
			if keys := caKeys(routesConfigMap(t, r, proxy)); len(keys) != 0 {
				t.Errorf("CA files %v projected for a refused reference", keys)
			}
			reason := map[string]string{"explicit": "UpstreamCAForbidden", "by name": "UpstreamCAUnusable"}[name]
			if ev := eventsOf(events, reason); len(ev) != 1 {
				t.Errorf("%s events are %q, want one", reason, ev)
			}
		})
	}
}

func TestProxyGateway_UpstreamCADoesNotLeakAcrossRoutes(t *testing.T) {
	ca := testCAPEM(t, "backend")
	with := tenantRoute("apps", "with", "a.example.com", httpsKey, "HTTPS", synKey+"upstream-tls-ca", "ca")
	without := tenantRoute("apps", "without", "b.example.com", httpsKey, "HTTPS")
	plain := tenantRoute("apps", "plain", "c.example.com")
	r, proxy, _ := statefulWorld(t, []string{"a.example.com", "b.example.com", "c.example.com"}, with, without, plain, caSecret("apps", "ca", ca))
	doc := parseV2(t, upstreamsOf(t, r, proxy))
	if got := onlyRoute(t, doc, "a.example.com").UpstreamTLS; got == nil || got.CA == "" {
		t.Errorf("the route with a CA has %+v", got)
	}
	if got := onlyRoute(t, doc, "b.example.com").UpstreamTLS; got != nil && got.CA != "" {
		t.Errorf("a route with no CA got %+v", got)
	}
	if got := onlyRoute(t, doc, "c.example.com"); got.UpstreamTLS != nil {
		t.Errorf("a plain route got %+v", got.UpstreamTLS)
	}
}

// A CA that cannot be had writes no CA, and no empty block either.
func TestProxyGateway_UpstreamCAMissingWritesNoCA(t *testing.T) {
	rt := tenantRoute("apps", "r", "a.example.com", httpsKey, "HTTPS", synKey+"upstream-tls-ca", "gone")
	r, proxy, events := statefulWorld(t, []string{"a.example.com"}, rt)
	got := onlyRoute(t, parseV2(t, upstreamsOf(t, r, proxy)), "a.example.com")
	if got.UpstreamTLS != nil && got.UpstreamTLS.CA != "" {
		t.Errorf("CA written for a Secret that is not there: %+v", got.UpstreamTLS)
	}
	if ev := eventsOf(events, "UpstreamCAUnusable"); len(ev) != 1 {
		t.Errorf("UpstreamCAUnusable events %q, want one", ev)
	}
	if got.UpstreamTLS == nil || got.UpstreamTLS.SNI == "" {
		t.Errorf("route lost its HTTPS upstream or derived SNI: %+v", got.UpstreamTLS)
	} else if got.UpstreamTLS.Verify != nil && !*got.UpstreamTLS.Verify {
		t.Errorf("verification was turned off: %+v", got.UpstreamTLS)
	}
}

func TestWriteRouteV2_EmptyUpstreamTLSIsNotWritten(t *testing.T) {
	var b strings.Builder
	writeRouteV2(&b, &routeCfg{servers: []backend{{addr: "10.0.0.1:80"}}, upstreamTLS: &upstreamTLSCfg{}})
	if strings.Contains(b.String(), "upstream_tls") {
		t.Errorf("an empty upstream_tls block is written:\n%s", b.String())
	}
}

func TestProxyGateway_HSTSIsWrittenForTheHost(t *testing.T) {
	rt := tenantRoute("edge", "r", "a.example.com", synKey+"hsts-max-age", "600", synKey+"hsts-include-subdomains", "true")
	bad := tenantRoute("edge", "bad", "b.example.com", synKey+"hsts-max-age", "soon")
	r, proxy, events := statefulWorld(t, []string{"a.example.com", "b.example.com"}, rt, bad)
	out := upstreamsOf(t, r, proxy)
	want := "    hsts:\n      max_age: 600\n      include_subdomains: true\n"
	if !strings.Contains(out, want) {
		t.Errorf("missing %q in\n%s", want, out)
	}
	if strings.Count(out, "hsts:") != 1 {
		t.Errorf("the host with an invalid policy has an hsts block:\n%s", out)
	}
	if ev := eventsOf(events, "InvalidHSTS"); len(ev) == 0 {
		t.Errorf("no InvalidHSTS event for the invalid value")
	}
}

// An HTTPRoute of a namespace that does not own the host does not set its
// HSTS, and cannot strip the owner's. The intruder's namespace sorts first, so
// it would win a first-writer race.
func TestProxyGateway_HSTSOfAHostOfAnotherNamespaceIsRefused(t *testing.T) {
	// Under Namespace the host belongs to the Gateway's namespace; under None
	// to the first namespace, in order, that programs a route on it.
	for _, ownership := range []string{"Namespace", "None"} {
		ownerNS, intruderNS := "edge", "aaa"
		if ownership == "None" {
			ownerNS, intruderNS = "aaa", "other"
		}
		for _, policy := range []string{"1", "off"} {
			t.Run("ownership="+ownership+"/hsts="+policy, func(t *testing.T) {
				// Under None the owner sets no HSTS, so only the ownership
				// check, not first-writer-wins, can refuse the intruder.
				owner := tenantRoute(ownerNS, "owner", "a.example.com", synKey+"hsts-max-age", "600")
				if ownership == "None" {
					owner = tenantRoute(ownerNS, "owner", "a.example.com")
				}
				key, val := synKey+"hsts-max-age", policy
				if policy == "off" {
					key, val = synKey+"hsts", "off"
				}
				intruder := tenantRoute(intruderNS, "intruder", "a.example.com", key, val)
				intruder.Spec.Rules = []gwv1.HTTPRouteRule{to("app", prefix("/intruder"))}
				proxy := testProxy("edge", "edge")
				proxy.Spec.HostOwnership = ownership
				r, proxy, events := statefulWorldOf(t, proxy, []string{"a.example.com"}, owner, intruder)
				out := upstreamsOf(t, r, proxy)
				if (ownership == "Namespace") != strings.Contains(out, "max_age: 600\n") || strings.Contains(out, "max_age: "+policy+"\n") || strings.Contains(out, "hsts: \"off\"") {
					t.Errorf("the owner's policy does not stand:\n%s", out)
				}
				if ev := eventsOf(events, "HostSettingConflict"); len(ev) != 1 {
					t.Errorf("HostSettingConflict events %q, want one", ev)
				}
			})
		}
	}
}

func TestProxyGateway_HSTSOfTheOwnerStandsWhenAnotherNamespaceAsks(t *testing.T) {
	owner := tenantRoute("apps", "owner", "a.example.com", synKey+"hsts-max-age", "600")
	intruder := tenantRoute("other", "intruder", "a.example.com", synKey+"hsts-max-age", "1")
	intruder.Spec.Rules = []gwv1.HTTPRouteRule{to("app", prefix("/other"))}
	proxy := testProxy("edge", "edge")
	proxy.Spec.HostOwnership = "None"
	r, proxy, _ := statefulWorldOf(t, proxy, []string{"a.example.com"}, owner, intruder)
	out := upstreamsOf(t, r, proxy)
	if !strings.Contains(out, "max_age: 600\n") || strings.Contains(out, "max_age: 1\n") {
		t.Errorf("the owner's policy does not stand:\n%s", out)
	}
}

func TestProxyGateway_StickySessions(t *testing.T) {
	with := tenantRoute("apps", "with", "a.example.com", synKey+"sticky-sessions", "true")
	r, proxy, _ := statefulWorld(t, []string{"a.example.com"}, with)
	doc := parseV2(t, upstreamsOf(t, r, proxy))
	if !doc.Proxy.StickySessions.Enabled || doc.Proxy.StickySessions.SecretFile != proxyStickyKeyFile {
		t.Errorf("sticky_sessions is %+v, want enabled with %s", doc.Proxy.StickySessions, proxyStickyKeyFile)
	}
	plain := tenantRoute("apps", "plain", "a.example.com")
	r, proxy, _ = statefulWorld(t, []string{"a.example.com"}, plain)
	if doc := parseV2(t, upstreamsOf(t, r, proxy)); doc.Proxy.StickySessions.Enabled {
		t.Errorf("sticky sessions are on with no route asking")
	}
}

// With no signing key to mount, the annotation is ignored and the HTTPRoute
// is told, as on an Ingress.
func TestSettleProgrammed_StickyWithoutAKeyIsIgnored(t *testing.T) {
	rt := tenantRoute("apps", "r", "a.example.com", synKey+"sticky-sessions", "true")
	events := record.NewFakeRecorder(8)
	r := &IngressReconciler{Recorder: events}
	m := &renderModel{}
	st := gatewayStatuses{programmed: map[types.NamespacedName]*gwProgrammed{
		client.ObjectKeyFromObject(rt): {ann: parseAnnotations(rt.Annotations), routes: []gwProgrammedRoute{{host: "a.example.com", rc: &routeCfg{}}}},
	}}
	r.settleProgrammed(context.Background(), m, []gwv1.HTTPRoute{*rt}, st)
	if m.sticky {
		t.Errorf("sticky sessions are on with no key file")
	}
	if ev := eventsOf(events, "StickySessionsUnavailable"); len(ev) != 1 {
		t.Errorf("StickySessionsUnavailable events %q, want one", ev)
	}
}

const goldenCA = `-----BEGIN CERTIFICATE-----
MIIBlTCCATygAwIBAgIUWSTZQmLBbjfkqOgqhWyeOed85bowCgYIKoZIzj0EAwIw
GTEXMBUGA1UEAwwOZ29sZGVuLWJhY2tlbmQwIBcNMjYxMjAxMDgwMjMyWhgPMjEy
NjExMDcwODAyMzJaMBkxFzAVBgNVBAMMDmdvbGRlbi1iYWNrZW5kMFkwEwYHKoZI
zj0CAQYIKoZIzj0DAQcDQgAE3cdvtozf0QXYZyoVmrSajOw6RXE5bInR592kWqx2
x5xrWQ2fs/4vqTMmLrA5UtFjLoN29jqNr8l7ExtM4tmh8qNgMF4wHQYDVR0OBBYE
FJkTsQ+jOSA4kVXAbR/bMbXeIBSeMB8GA1UdIwQYMBaAFJkTsQ+jOSA4kVXAbR/b
MbXeIBSeMA8GA1UdEwEB/wQFMAMBAf8wCwYDVR0PBAQDAgIEMAoGCCqGSM49BAMC
A0cAMEQCIH+s9saKCz4dBCWDyL5/zB1gnWO/V3x2nPov+/RFtiBPAiA0lqIGYFgJ
lMckyl0bn/YUFgircz3UcTRYyKy9SKrFgQ==
-----END CERTIFICATE-----
`

// What the proxy writes for HTTPRoutes that carry the CA, HSTS and sticky
// annotations, pinned.
func TestProxyGateway_StatefulAnnotationsOutputIsPinned(t *testing.T) {
	proxy := testProxy("edge", "edge")
	proxy.Spec.HostOwnership = "None"
	r, proxy, _ := statefulWorldOf(t, proxy, []string{"ca.example.com", "hsts.example.com", "both.example.com", "plain.example.com"},
		tenantRoute("apps", "ca", "ca.example.com", httpsKey, "HTTPS", synKey+"upstream-tls-ca", "ca"),
		tenantRoute("apps", "hsts", "hsts.example.com", synKey+"hsts-max-age", "600", synKey+"hsts-preload", "true"),
		tenantRoute("apps", "both", "both.example.com", httpsKey, "HTTPS", synKey+"upstream-tls-ca", "ca",
			synKey+"hsts-max-age", "300", synKey+"sticky-sessions", "true"),
		tenantRoute("apps", "plain", "plain.example.com"),
		caSecret("apps", "ca", goldenCA))
	rendered := upstreamsOf(t, r, proxy)
	path := filepath.Join("testdata", "render", "proxy_gateway_stateful_annotations.yaml")
	if *updateGolden {
		if err := os.WriteFile(path, []byte(rendered), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (run with -update-golden to create it)", err)
	}
	if string(want) != rendered {
		t.Errorf("rendered routes differ from %s (run with -update-golden after checking the change):\n%s", path, rendered)
	}
}

func TestProxyGateway_HSTSDelegation(t *testing.T) {
	// The Gateway is in "edge", which owns the host under Namespace; the
	// route that sets the HSTS is in "apps".
	for _, delegate := range []bool{false, true} {
		t.Run(fmt.Sprintf("delegate=%v", delegate), func(t *testing.T) {
			rt := tenantRoute("apps", "r", "a.example.com", synKey+"hsts-max-age", "600")
			proxy := testProxy("edge", "edge")
			proxy.Spec.GatewayHSTSDelegation = delegate
			r, proxy, events := statefulWorldOf(t, proxy, []string{"a.example.com"}, rt)
			out := upstreamsOf(t, r, proxy)
			if got := strings.Contains(out, "max_age: 600\n"); got != delegate {
				t.Errorf("hsts of the route set = %v, want %v:\n%s", got, delegate, out)
			}
			wantConflicts := 1
			if delegate {
				wantConflicts = 0
			}
			if ev := eventsOf(events, "HostSettingConflict"); len(ev) != wantConflicts {
				t.Errorf("HostSettingConflict events %q, want %d", ev, wantConflicts)
			}
		})
	}
}

func TestProxyGateway_HSTSDelegationStopsAtTheGateway(t *testing.T) {
	second := gateway("other", "web2", httpListener("la", 80, "a.example.com"))
	// Under None the first namespace to program the host owns it.
	for _, tc := range []struct {
		name string
		objs []client.Object
	}{
		{"a route on another Gateway", []client.Object{
			&second,
			tenantRoute("edge", "owner", "a.example.com", synKey+"hsts-max-age", "600"),
			func() *gwv1.HTTPRoute {
				rt := tenantRoute("other", "intruder", "a.example.com", synKey+"hsts", "off")
				rt.Spec.ParentRefs = []gwv1.ParentReference{{Namespace: ptr(gwv1.Namespace("other")), Name: "web2"}}
				rt.Spec.Rules = []gwv1.HTTPRouteRule{to("app", prefix("/intruder"))}
				return rt
			}(),
		}},
		{"a host the Gateway's namespace does not own", []client.Object{
			tenantRoute("aaa", "owner", "a.example.com", synKey+"hsts-max-age", "600"),
			func() *gwv1.HTTPRoute {
				rt := tenantRoute("other", "intruder", "a.example.com", synKey+"hsts", "off")
				rt.Spec.Rules = []gwv1.HTTPRouteRule{to("app", prefix("/intruder"))}
				return rt
			}(),
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proxy := testProxy("edge", "edge")
			proxy.Spec.HostOwnership = "None"
			proxy.Spec.GatewayHSTSDelegation = true
			r, proxy, events := statefulWorldOf(t, proxy, []string{"a.example.com"}, tc.objs...)
			out := upstreamsOf(t, r, proxy)
			if !strings.Contains(out, "max_age: 600\n") || strings.Contains(out, "hsts: \"off\"") {
				t.Errorf("the owner's policy does not stand:\n%s", out)
			}
			if ev := eventsOf(events, "HostSettingConflict"); len(ev) != 1 {
				t.Errorf("HostSettingConflict events %q, want one", ev)
			}
		})
	}
}

func TestProxyGateway_HSTSDelegationOwnerReplacesADelegatedRoute(t *testing.T) {
	// "aaa" renders before "edge", the Gateway's namespace and the owner.
	delegated := tenantRoute("aaa", "delegated", "a.example.com", synKey+"hsts", "off")
	delegated.Spec.Rules = []gwv1.HTTPRouteRule{to("app", prefix("/d"))}
	owner := tenantRoute("edge", "owner", "a.example.com", synKey+"hsts-max-age", "600")
	proxy := testProxy("edge", "edge")
	proxy.Spec.GatewayHSTSDelegation = true
	events := &objEvents{}
	r, proxy := statefulWorldRecording(t, proxy, []string{"a.example.com"}, events, delegated, owner)
	out := upstreamsOf(t, r, proxy)
	if !strings.Contains(out, "max_age: 600\n") || strings.Contains(out, "hsts: \"off\"") {
		t.Errorf("want the owner's policy:\n%s", out)
	}
	if ev := events.reason("HostSettingConflict"); len(ev) != 1 || !strings.HasPrefix(ev[0], "aaa/delegated ") {
		t.Errorf("HostSettingConflict events %q, want one on aaa/delegated", ev)
	}
}

func TestProxyGateway_HSTSDelegationHonoursAllowedRoutes(t *testing.T) {
	rt := tenantRoute("apps", "r", "a.example.com", synKey+"hsts-max-age", "600")
	proxy := testProxy("edge", "edge")
	proxy.Spec.GatewayHSTSDelegation = true
	l := httpListener("la", 80, "a.example.com")
	l.AllowedRoutes = &gwv1.AllowedRoutes{Namespaces: &gwv1.RouteNamespaces{From: ptr(gwv1.NamespacesFromSame)}}
	gw := gateway("edge", "web", l)
	r, proxy, _ := statefulWorldOf(t, proxy, nil, rt)
	// Swap the Gateway for one that admits only its own namespace.
	var cur gwv1.Gateway
	if err := r.Get(context.Background(), client.ObjectKeyFromObject(&gw), &cur); err != nil {
		t.Fatal(err)
	}
	cur.Spec.Listeners = gw.Spec.Listeners
	if err := r.Update(context.Background(), &cur); err != nil {
		t.Fatal(err)
	}
	mustReconcileRoutes(t, r, proxy)
	if out := upstreamsOf(t, r, proxy); strings.Contains(out, "max_age: 600") {
		t.Errorf("a route the listener does not admit set the hsts:\n%s", out)
	}
}

func TestProxyGateway_HSTSDelegationCountsTheFirstGatewayOnly(t *testing.T) {
	second := gateway("other", "web2", httpListener("la", 80, "a.example.com"))
	intruder := tenantRoute("other", "intruder", "a.example.com", synKey+"hsts", "off")
	intruder.Spec.ParentRefs = []gwv1.ParentReference{
		{Namespace: ptr(gwv1.Namespace("other")), Name: "web2"},
		{Namespace: ptr(gwv1.Namespace("edge")), Name: "web"}}
	intruder.Spec.Rules = []gwv1.HTTPRouteRule{to("app", prefix("/intruder"))}
	proxy := testProxy("edge", "edge")
	proxy.Spec.HostOwnership = "None"
	proxy.Spec.GatewayHSTSDelegation = true
	r, proxy, events := statefulWorldOf(t, proxy, []string{"a.example.com"}, &second,
		tenantRoute("edge", "owner", "a.example.com", synKey+"hsts-max-age", "600"), intruder)
	out := upstreamsOf(t, r, proxy)
	if !strings.Contains(out, "max_age: 600\n") || strings.Contains(out, "hsts: \"off\"") {
		t.Errorf("the owner's policy does not stand:\n%s", out)
	}
	if ev := eventsOf(events, "HostSettingConflict"); len(ev) != 1 {
		t.Errorf("HostSettingConflict events %q, want one", ev)
	}
}
