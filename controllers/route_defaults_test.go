package controllers

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	corev1 "k8s.io/api/core/v1"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// proxyRoutes reconciles a proxy with the given route defaults over objs, in
// a class named public, and returns the routes it rendered.
func proxyRoutes(t *testing.T, defaults *synapsev1alpha1.RouteDefaultsSpec, objs ...client.Object) (string, v2File) {
	t.Helper()
	edge := testProxy("synapse-os", "edge")
	edge.Spec.RouteDefaults = defaults
	r := newRouteReconciler(t, append([]client.Object{edge, classFor("public", edge)}, objs...)...)
	mustReconcileRoutes(t, r, edge)
	rendered := upstreamsOf(t, r, edge)
	return rendered, parseV2(t, rendered)
}

func publicIngress(name, host, path string, kv ...string) *networkingv1.Ingress {
	ing := routedIngress(name, ptr("public"), host)
	ing.Spec.Rules[0].HTTP.Paths[0].Path = path
	if len(kv) > 0 {
		annotated(ing, kv...)
	}
	return ing
}

func wantSwitches(t *testing.T, what string, r v2Route, ff, cb *bool) {
	t.Helper()
	if (r.ForwardedFor == nil) != (ff == nil) || (ff != nil && *r.ForwardedFor != *ff) {
		t.Errorf("%s: forwarded_for is %v, want %v", what, r.ForwardedFor, ff)
	}
	if (r.CircuitBreaker == nil) != (cb == nil) || (cb != nil && *r.CircuitBreaker != *cb) {
		t.Errorf("%s: circuit_breaker is %v, want %v", what, r.CircuitBreaker, cb)
	}
}

func TestRouteDefaults_EachDefaultAlone(t *testing.T) {
	ing := publicIngress("shop", "shop.example.com", "/")
	rx := publicIngress("api", "api.example.com", "/v[0-9]+/.*", "use-regex", "true")
	redir := publicIngress("old", "old.example.com", "/", "permanent-redirect", "https://new.example.com")
	cases := []struct {
		name     string
		defaults *synapsev1alpha1.RouteDefaultsSpec
		ff, cb   *bool
	}{
		{"forwardedFor", &synapsev1alpha1.RouteDefaultsSpec{ForwardedFor: ptr(false)}, ptr(false), nil},
		{"circuitBreaker", &synapsev1alpha1.RouteDefaultsSpec{CircuitBreaker: ptr(false)}, nil, ptr(false)},
		{"both", &synapsev1alpha1.RouteDefaultsSpec{ForwardedFor: ptr(false), CircuitBreaker: ptr(false)}, ptr(false), ptr(false)},
		{"true writes nothing", &synapsev1alpha1.RouteDefaultsSpec{ForwardedFor: ptr(true), CircuitBreaker: ptr(true)}, nil, nil},
		{"unset writes nothing", nil, nil, nil},
		{"empty writes nothing", &synapsev1alpha1.RouteDefaultsSpec{}, nil, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rendered, doc := proxyRoutes(t, tc.defaults, ing, rx, redir)
			wantSwitches(t, "plain route", doc.Hosts["shop.example.com"].Paths["/"], tc.ff, tc.cb)
			if len(doc.Hosts["api.example.com"].Paths) == 0 {
				t.Fatalf("no regex route:\n%s", rendered)
			}
			for key, route := range doc.Hosts["api.example.com"].Paths {
				wantSwitches(t, "regex route "+key, route, tc.ff, tc.cb)
			}
			redirect := doc.Hosts["old.example.com"].Paths["/"]
			if redirect.Redirect == nil {
				t.Fatalf("no redirect route:\n%s", rendered)
			}
			wantSwitches(t, "redirect route", redirect, tc.ff, tc.cb)
		})
	}
}

func TestRouteDefaults_AnAnnotationBeatsTheDefault(t *testing.T) {
	off := &synapsev1alpha1.RouteDefaultsSpec{ForwardedFor: ptr(false), CircuitBreaker: ptr(false)}
	t.Run("true re-enables one route under a false default", func(t *testing.T) {
		_, doc := proxyRoutes(t, off,
			publicIngress("on", "on.example.com", "/", "forwarded-for", "true", "circuit-breaker", "TRUE"),
			publicIngress("half", "half.example.com", "/", "forwarded-for", "true"),
			publicIngress("plain", "plain.example.com", "/"))
		wantSwitches(t, "both annotated true", doc.Hosts["on.example.com"].Paths["/"], nil, nil)
		wantSwitches(t, "forwarded-for true", doc.Hosts["half.example.com"].Paths["/"], nil, ptr(false))
		wantSwitches(t, "no annotation", doc.Hosts["plain.example.com"].Paths["/"], ptr(false), ptr(false))
	})
	t.Run("false under an unset default", func(t *testing.T) {
		_, doc := proxyRoutes(t, nil,
			publicIngress("off", "off.example.com", "/", "forwarded-for", "false"),
			publicIngress("plain", "plain.example.com", "/"))
		wantSwitches(t, "annotated", doc.Hosts["off.example.com"].Paths["/"], ptr(false), nil)
		wantSwitches(t, "plain", doc.Hosts["plain.example.com"].Paths["/"], nil, nil)
	})
	t.Run("false under a true default", func(t *testing.T) {
		_, doc := proxyRoutes(t, &synapsev1alpha1.RouteDefaultsSpec{ForwardedFor: ptr(true)},
			publicIngress("off", "off.example.com", "/", "forwarded-for", "false"))
		wantSwitches(t, "annotated", doc.Hosts["off.example.com"].Paths["/"], ptr(false), nil)
	})
	t.Run("a garbage annotation keeps the default", func(t *testing.T) {
		_, doc := proxyRoutes(t, off, publicIngress("bad", "bad.example.com", "/", "forwarded-for", "maybe"))
		wantSwitches(t, "garbage", doc.Hosts["bad.example.com"].Paths["/"], ptr(false), ptr(false))
	})
}

// A passthrough host terminates nothing and an ACME solver route is the
// operator's own: neither takes the defaults.
func TestRouteDefaults_PassthroughAndSolverRoutesTakeNone(t *testing.T) {
	off := &synapsev1alpha1.RouteDefaultsSpec{ForwardedFor: ptr(false), CircuitBreaker: ptr(false)}
	pt := publicIngress("raw", "raw.example.com", "/", "ssl-passthrough", "true")
	shop := publicIngress("shop", "shop.example.com", "/")
	solver := publicIngress("cm-acme-http-solver-1", "shop.example.com", "/.well-known/acme-challenge/tok")
	rendered, doc := proxyRoutes(t, off, pt, shop, solver)

	wantSwitches(t, "the shop route", doc.Hosts["shop.example.com"].Paths["/"], ptr(false), ptr(false))
	if !strings.Contains(rendered, "passthrough: true") || len(doc.Hosts["raw.example.com"].Paths) != 0 {
		t.Errorf("raw.example.com is not a passthrough host:\n%s", rendered)
	}
	var solverRoutes int
	for key, route := range doc.Hosts["shop.example.com"].Paths {
		if strings.HasPrefix(key, "/.well-known/acme-challenge") {
			solverRoutes++
			wantSwitches(t, "solver route "+key, route, nil, nil)
		}
	}
	if solverRoutes == 0 {
		t.Fatalf("no solver route on shop.example.com:\n%s", rendered)
	}
	for _, key := range []string{"forwarded_for", "circuit_breaker"} {
		if n := strings.Count(rendered, key); n != 1 {
			t.Errorf("%s written %d times, want once (the shop route):\n%s", key, n, rendered)
		}
	}
}

// What the proxy writes for Ingresses of every kind, pinned.
func TestRouteDefaults_OutputIsPinned(t *testing.T) {
	off := &synapsev1alpha1.RouteDefaultsSpec{ForwardedFor: ptr(false), CircuitBreaker: ptr(false)}
	rendered, _ := proxyRoutes(t, off,
		publicIngress("shop", "shop.example.com", "/"),
		publicIngress("solver", "shop.example.com", "/.well-known/acme-challenge/tok"),
		publicIngress("api", "api.example.com", "/v[0-9]+/.*", "use-regex", "true"),
		publicIngress("old", "old.example.com", "/", "permanent-redirect", "https://new.example.com"),
		publicIngress("keep", "keep.example.com", "/", "forwarded-for", "true"),
		publicIngress("raw", "raw.example.com", "/", "ssl-passthrough", "true"))
	path := filepath.Join("testdata", "render", "proxy_route_defaults.yaml")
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

// A route of a SynapseProxy Gateway is served by the proxy, so it takes the
// defaults, whether a plain path or an expression chooses it.
func TestRouteDefaults_GatewayRoutes(t *testing.T) {
	const key = "synapse.gen0sec.com/"
	w := newGwWorld()
	w.in.gateways = []gwv1.Gateway{gateway("edge", "web",
		httpListener("http", 80, "a.example.com"), httpListener("http2", 80, "b.example.com"), httpListener("http3", 80, "c.example.com"))}
	plain := httpRoute("plain", []string{"a.example.com"}, to("app", prefix("/")))
	expr := httpRoute("expr", []string{"b.example.com"}, to("app", onMethod("GET", prefix("/"))))
	on := httpRoute("on", []string{"c.example.com"}, to("app", prefix("/")))
	on.Annotations = map[string]string{key + "forwarded-for": "true"}
	w.in.routes = []gwv1.HTTPRoute{plain, expr, on}
	w.model.defaultForwardedFor, w.model.defaultCircuitBreaker = ptr(false), ptr(false)
	m, _ := w.translate()
	hosts := parseV2(t, renderUpstreamsV2(m)).Hosts
	for host, ff := range map[string]*bool{"a.example.com": ptr(false), "b.example.com": ptr(false), "c.example.com": nil} {
		if len(hosts[host].Paths) != 1 {
			t.Fatalf("%s has %d routes, want 1", host, len(hosts[host].Paths))
		}
		for k, route := range hosts[host].Paths {
			wantSwitches(t, host+" "+k, route, ff, ptr(false))
		}
	}
}

// The whole path: spec.routeDefaults of the proxy reaches an Ingress and an
// HTTPRoute that it serves.
func TestRouteDefaults_ReconcileReachesIngressAndHTTPRoute(t *testing.T) {
	edge := testProxy("edge", "edge")
	edge.Spec.RouteDefaults = &synapsev1alpha1.RouteDefaultsSpec{ForwardedFor: ptr(false)}
	rt := httpRoute("gw", []string{"c.example.com"}, to("app", prefix("/")))
	gw := gateway("edge", "web", httpListener("http", 80, "c.example.com"))
	gc := gwClass("edge", "edge", "edge")
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "app"}}
	svc.Spec.ClusterIP = "10.0.0.1"
	ing := publicIngress("shop", "shop.example.com", "/")
	ing.Namespace = "edge"
	r := &SynapseRouteReconciler{
		Client: fake.NewClientBuilder().WithScheme(proxyTestScheme(t)).
			WithObjects(edge, classFor("public", edge), ing, &gc, &gw, &rt, svc,
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "apps"}}, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "edge"}}).
			WithStatusSubresource(&gwv1.GatewayClass{}, &gwv1.Gateway{}, &gwv1.HTTPRoute{}, &networkingv1.Ingress{}).Build(),
		ClusterDomain: "cluster.local", GatewayAPI: true, Recorder: record.NewFakeRecorder(32),
	}
	mustReconcileRoutes(t, r, edge)
	doc := parseV2(t, upstreamsOf(t, r, edge))
	wantSwitches(t, "ingress", doc.Hosts["shop.example.com"].Paths["/"], ptr(false), nil)
	wantSwitches(t, "httproute", doc.Hosts["c.example.com"].Paths["/"], ptr(false), nil)
}

// The older modes have no proxy, so no defaults.
func TestRouteDefaults_TheOlderModesWriteNone(t *testing.T) {
	rendered, _ := renderIngressesWith(t, "cluster.local", ingressIn("zzz", "shop", "shop.example.com", "/"))
	if strings.Contains(rendered, "forwarded_for") || strings.Contains(rendered, "circuit_breaker") {
		t.Errorf("an older mode writes a switch:\n%s", rendered)
	}
}
