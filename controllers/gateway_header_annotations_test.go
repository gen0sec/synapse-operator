package controllers

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"
)

const nginxKey = "nginx.ingress.kubernetes.io/"

// withFilters returns rule with the filters added.
func withFilters(rule gwv1.HTTPRouteRule, f ...gwv1.HTTPRouteFilter) gwv1.HTTPRouteRule {
	rule.Filters = append(rule.Filters, f...)
	return rule
}

func reqFilter(f gwv1.HTTPHeaderFilter) gwv1.HTTPRouteFilter {
	return gwv1.HTTPRouteFilter{Type: gwv1.HTTPRouteFilterRequestHeaderModifier, RequestHeaderModifier: &f}
}

func respFilter(f gwv1.HTTPHeaderFilter) gwv1.HTTPRouteFilter {
	return gwv1.HTTPRouteFilter{Type: gwv1.HTTPRouteFilterResponseHeaderModifier, ResponseHeaderModifier: &f}
}

func hdr(name, value string) gwv1.HTTPHeader {
	return gwv1.HTTPHeader{Name: gwv1.HTTPHeaderName(name), Value: value}
}

// routeWith is an HTTPRoute with the annotations on host, whose one rule is
// chosen by its path, or by an expression when expr is true.
func routeWith(host string, expr bool, rule func(gwv1.HTTPRouteRule) gwv1.HTTPRouteRule, kv ...string) gwv1.HTTPRoute {
	rt := annotatedRoute("r", host, expr, kv...)
	rt.Spec.Rules[0] = rule(rt.Spec.Rules[0])
	return rt
}

func eachKind(t *testing.T, f func(t *testing.T, expr bool)) {
	t.Helper()
	for _, expr := range []bool{false, true} {
		name := "plain"
		if expr {
			name = "expression"
		}
		t.Run(name, func(t *testing.T) { f(t, expr) })
	}
}

// request-headers and response-headers are read on an HTTPRoute of a
// SynapseProxy Gateway as an Ingress reads them.
func TestProxyGateway_HeaderAnnotations(t *testing.T) {
	eachKind(t, func(t *testing.T, expr bool) {
		rt := annotatedRoute("r", "a.example.com", expr,
			synKey+"request-headers", "X-Req: one, X-Other: two", synKey+"response-headers", "X-Resp: three")
		doc, _ := translated(t, rt)
		r := onlyRoute(t, doc, "a.example.com")
		if want := []string{"X-Req: one", "X-Other: two"}; !slices.Equal(r.Headers.Request, want) {
			t.Errorf("request headers are %q, want %q", r.Headers.Request, want)
		}
		if want := []string{"X-Resp: three"}; !slices.Equal(r.Headers.Response, want) {
			t.Errorf("response headers are %q, want %q", r.Headers.Response, want)
		}
	})
}

// A header a filter of the rule sets, adds to or removes beats an annotation
// that names it, in any case; the annotation's other headers still apply.
// The rule's other HTTPRoute rules, with no filter, keep the annotation.
func TestProxyGateway_HeaderFilterBeatsAnnotation(t *testing.T) {
	eachKind(t, func(t *testing.T, expr bool) {
		rt := routeWith("a.example.com", expr, func(rule gwv1.HTTPRouteRule) gwv1.HTTPRouteRule {
			return withFilters(rule,
				reqFilter(gwv1.HTTPHeaderFilter{Set: []gwv1.HTTPHeader{hdr("X-Set", "native")}, Add: []gwv1.HTTPHeader{hdr("X-Add", "native")}, Remove: []string{"X-Gone"}}),
				respFilter(gwv1.HTTPHeaderFilter{Set: []gwv1.HTTPHeader{hdr("X-Resp", "native")}}))
		}, synKey+"request-headers", "x-set: ann, X-ADD: ann, X-Gone: ann, X-Keep: ann",
			synKey+"response-headers", "x-resp: ann, X-RKeep: ann")
		doc, _ := translated(t, rt)
		r := onlyRoute(t, doc, "a.example.com")
		for _, line := range r.Headers.Request {
			if strings.HasSuffix(line, ": ann") && !strings.HasPrefix(line, "X-Keep") {
				t.Errorf("request header %q came from the annotation, the filter wins", line)
			}
		}
		if !slices.Contains(r.Headers.Request, "X-Keep: ann") || !slices.Contains(r.Headers.Request, "X-Set: native") {
			t.Errorf("request headers are %q, want X-Keep from the annotation and X-Set from the filter", r.Headers.Request)
		}
		if want := []string{"X-RKeep: ann", "X-Resp: native"}; !slices.Equal(r.Headers.Response, want) {
			t.Errorf("response headers are %q, want %q", r.Headers.Response, want)
		}
		if got := r.Transforms.RequestHeaders; len(got) != 1 || !slices.Equal(got[0].Remove, []string{"X-Gone"}) || len(got[0].Add["X-Add"]) != 1 {
			t.Errorf("request transforms are %+v, want the filter's remove and add only", got)
		}
	})
}

// Shadowing is for the rule whose filter names the header.
func TestProxyGateway_HeaderShadowIsPerRule(t *testing.T) {
	filtered := withFilters(to("app", prefix("/a")), reqFilter(gwv1.HTTPHeaderFilter{Set: []gwv1.HTTPHeader{hdr("X-H", "native")}}))
	free := to("app2", prefix("/b"))
	rt := httpRoute("r", []string{"a.example.com"}, filtered, free)
	rt.Annotations = map[string]string{synKey + "request-headers": "X-H: ann"}
	doc, _ := translated(t, rt)
	for key, r := range doc.Hosts["a.example.com"].Paths {
		want := "X-H: ann"
		if key == "/a" {
			want = "X-H: native"
		}
		if !slices.Equal(r.Headers.Request, []string{want}) {
			t.Errorf("route %q has request headers %q, want %q", key, r.Headers.Request, want)
		}
	}
}

// The redirect annotations make every route of the HTTPRoute a redirect, as
// they do on an Ingress.
func TestProxyGateway_RedirectAnnotations(t *testing.T) {
	cases := []struct {
		name   string
		kv     []string
		status int
		to     string
	}{
		{"permanent", []string{synKey + "permanent-redirect", "https://new.example.com/"}, 301, "https://new.example.com/"},
		{"temporal", []string{synKey + "temporal-redirect", "https://t.example.com/"}, 302, "https://t.example.com/"},
		{"permanent code", []string{synKey + "permanent-redirect", "https://n.example.com/", synKey + "permanent-redirect-code", "308"}, 308, "https://n.example.com/"},
		{"temporal code", []string{synKey + "temporal-redirect", "https://n.example.com/", synKey + "temporal-redirect-code", "307"}, 307, "https://n.example.com/"},
		{"nginx", []string{nginxKey + "permanent-redirect", "https://nx.example.com/"}, 301, "https://nx.example.com/"},
		{"permanent wins", []string{synKey + "permanent-redirect", "https://p.example.com/", synKey + "temporal-redirect", "https://t.example.com/"}, 301, "https://p.example.com/"},
		{"refused code keeps the default", []string{synKey + "permanent-redirect", "https://n.example.com/", synKey + "permanent-redirect-code", "200"}, 301, "https://n.example.com/"},
	}
	for _, tc := range cases {
		eachKind(t, func(t *testing.T, expr bool) {
			rt := annotatedRoute("r", "a.example.com", expr, tc.kv...)
			doc, _ := translated(t, rt)
			r := onlyRoute(t, doc, "a.example.com")
			if r.Redirect == nil || r.Redirect.Status != tc.status || r.Redirect.Location != tc.to {
				t.Errorf("%s: redirect is %+v, want %d to %s", tc.name, r.Redirect, tc.status, tc.to)
			}
		})
	}
	// Every match of the HTTPRoute, whatever its kind.
	rt := httpRoute("r", []string{"a.example.com"}, to("app", prefix("/a")), to("app2", prefix("/b")), to("app3", onMethod("GET", prefix("/c"))))
	rt.Annotations = map[string]string{synKey + "temporal-redirect": "https://x.example.com/"}
	doc, _ := translated(t, rt)
	paths := doc.Hosts["a.example.com"].Paths
	if len(paths) != 3 {
		t.Fatalf("got %d routes, want 3", len(paths))
	}
	for key, r := range paths {
		if r.Redirect == nil || r.Redirect.Status != 302 {
			t.Errorf("route %q: redirect is %+v, want 302", key, r.Redirect)
		}
	}
}

// A native RequestRedirect filter is refused with its rule today, so no served
// rule meets both: the annotation does not revive it.
func TestProxyGateway_NativeRedirectRuleStaysRefused(t *testing.T) {
	rt := routeWith("a.example.com", false, func(rule gwv1.HTTPRouteRule) gwv1.HTTPRouteRule {
		return withFilters(rule, gwv1.HTTPRouteFilter{Type: gwv1.HTTPRouteFilterRequestRedirect, RequestRedirect: &gwv1.HTTPRequestRedirectFilter{}})
	}, synKey+"permanent-redirect", "https://x.example.com/")
	doc, _ := translated(t, rt)
	if got := doc.Hosts["a.example.com"].Paths; len(got) != 0 {
		t.Errorf("routes are %+v, want none for a refused rule", got)
	}
}

// backend-protocol and the upstream TLS annotations are read as on an Ingress,
// with the server name taken from the Service when none is given.
func TestProxyGateway_UpstreamTLSAnnotations(t *testing.T) {
	cases := []struct {
		name    string
		kv      []string
		ssl     bool
		verify  *bool
		sni     string
		noBlock bool
	}{
		{"https names the Service", []string{synKey + "backend-protocol", "HTTPS"}, true, nil, "app.apps.svc.cluster.local", false},
		{"nginx backend-protocol", []string{nginxKey + "backend-protocol", "https"}, true, nil, "app.apps.svc.cluster.local", false},
		{"verify off", []string{synKey + "backend-protocol", "HTTPS", synKey + "upstream-tls-verify", "false"}, true, ptr(false), "app.apps.svc.cluster.local", false},
		{"nginx verify", []string{synKey + "backend-protocol", "HTTPS", nginxKey + "proxy-ssl-verify", "on"}, true, ptr(true), "app.apps.svc.cluster.local", false},
		{"sni", []string{synKey + "backend-protocol", "HTTPS", synKey + "upstream-tls-sni", "internal.example.com"}, true, nil, "internal.example.com", false},
		{"nginx sni", []string{synKey + "backend-protocol", "HTTPS", nginxKey + "proxy-ssl-name", "n.example.com"}, true, nil, "n.example.com", false},
		{"http says nothing", []string{synKey + "backend-protocol", "HTTP", synKey + "upstream-tls-sni", "x.example.com"}, false, nil, "", true},
	}
	for _, tc := range cases {
		eachKind(t, func(t *testing.T, expr bool) {
			doc, _ := translated(t, annotatedRoute("r", "a.example.com", expr, tc.kv...))
			r := onlyRoute(t, doc, "a.example.com")
			if r.SSLEnabled == nil || *r.SSLEnabled != tc.ssl {
				t.Errorf("%s: ssl_enabled is %v, want %t", tc.name, r.SSLEnabled, tc.ssl)
			}
			if tc.noBlock {
				if r.UpstreamTLS != nil {
					t.Errorf("%s: upstream_tls is %+v, want none", tc.name, r.UpstreamTLS)
				}
				return
			}
			u := r.UpstreamTLS
			if u == nil || u.SNI != tc.sni || (tc.verify == nil) != (u.Verify == nil) || (tc.verify != nil && *u.Verify != *tc.verify) {
				t.Errorf("%s: upstream_tls is %+v, want sni %q verify %v", tc.name, u, tc.sni, tc.verify)
			}
		})
	}
}

// The annotations of one HTTPRoute do not reach another on the host.
func TestProxyGateway_HeaderRedirectAndTLSAnnotationsDoNotLeak(t *testing.T) {
	loud := annotatedRoute("loud", "a.example.com", false,
		synKey+"request-headers", "X-L: 1", synKey+"response-headers", "X-L: 1", synKey+"backend-protocol", "HTTPS")
	redirecting := httpRoute("redir", []string{"a.example.com"}, to("app4", prefix("/r")))
	redirecting.Annotations = map[string]string{synKey + "permanent-redirect": "https://x.example.com/"}
	quietPlain := httpRoute("quiet", []string{"a.example.com"}, to("app2", prefix("/other")))
	quietExpr := httpRoute("quietx", []string{"a.example.com"}, to("app3", onMethod("GET", prefix("/third"))))
	doc, _ := translated(t, loud, redirecting, quietPlain, quietExpr)
	for key, r := range doc.Hosts["a.example.com"].Paths {
		ours := strings.Contains(strings.Join([]string{r.Upstream}, ""), "10.0.0.1")
		redirect := strings.Contains(r.Upstream, "10.0.0.4")
		set := len(r.Headers.Request)+len(r.Headers.Response) > 0 || (r.SSLEnabled != nil && *r.SSLEnabled) || r.UpstreamTLS != nil
		if set != ours {
			t.Errorf("route %q: headers or TLS written is %t, want %t", key, set, ours)
		}
		if (r.Redirect != nil) != redirect {
			t.Errorf("route %q: redirect is %+v, want one only on the redirecting route", key, r.Redirect)
		}
	}
}

// The translation alone carries out none of the annotations that need the
// cluster or the rest of the render (the CA Secret, a host's HSTS owner, the
// sticky switch): the caller settles them.
func TestProxyGateway_TranslationLeavesStatefulAnnotationsToTheCaller(t *testing.T) {
	plain, _ := translated(t, annotatedRoute("r", "a.example.com", false))
	for _, kv := range [][]string{
		{synKey + "upstream-tls-ca", "ca-secret"},
		{synKey + "hsts", "true", synKey + "hsts-max-age", "31536000"},
		{synKey + "sticky-sessions", "true"},
	} {
		withIt, st := translated(t, annotatedRoute("r", "a.example.com", false, kv...))
		if onlyRoute(t, withIt, "a.example.com").UpstreamTLS != nil {
			t.Errorf("%v: upstream_tls written, want none", kv)
		}
		if len(st.annotationRefused) != 0 {
			t.Errorf("%v: refused %v, want none", kv, st.annotationRefused)
		}
	}
	_ = plain
}

// Everything the annotations ask is written, and what cannot be is reported
// on the HTTPRoute as an event.
func TestProxyGateway_HeaderRedirectAndTLSEvents(t *testing.T) {
	proxy := testProxy("edge", "edge")
	gw := gateway("edge", "web", httpListener("http", 80, "c.example.com"), httpListener("h2", 80, "d.example.com"), httpListener("h3", 80, "e.example.com"))
	gc := gwClass("edge", "edge", "edge")
	shadow := routeWith("c.example.com", false, func(rule gwv1.HTTPRouteRule) gwv1.HTTPRouteRule {
		return withFilters(rule, reqFilter(gwv1.HTTPHeaderFilter{Set: []gwv1.HTTPHeader{hdr("X-A", "n")}}),
			respFilter(gwv1.HTTPHeaderFilter{Remove: []string{"X-B"}}))
	}, synKey+"request-headers", "X-A: a, X-C: c", synKey+"response-headers", "x-b: b",
		synKey+"permanent-redirect", "https://x.example.com/", synKey+"permanent-redirect-code", "200")
	shadow.Name = "shadow"
	ambiguous := httpRoute("ambiguous", []string{"d.example.com"}, gwv1.HTTPRouteRule{
		Matches:     []gwv1.HTTPRouteMatch{prefix("/")},
		BackendRefs: []gwv1.HTTPBackendRef{backendRef("", "app"), backendRef("", "app2")},
	})
	ambiguous.Annotations = map[string]string{synKey + "backend-protocol": "HTTPS", synKey + "upstream-tls-verify": "maybe", synKey + "upstream-tls-sni": "bad name"}
	named := httpRoute("named", []string{"e.example.com"}, gwv1.HTTPRouteRule{
		Matches:     []gwv1.HTTPRouteMatch{prefix("/")},
		BackendRefs: []gwv1.HTTPBackendRef{backendRef("", "app"), backendRef("", "app2")},
	})
	named.Annotations = map[string]string{synKey + "backend-protocol": "HTTPS"}
	objs := []any{proxy, &gc, &gw, &shadow, &ambiguous, &named}
	_ = objs
	events := record.NewFakeRecorder(64)
	var svcs []*corev1.Service
	for i, n := range []string{"app", "app2"} {
		s := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: n}}
		s.Spec.ClusterIP = "10.0.0." + string(rune('1'+i))
		svcs = append(svcs, s)
	}
	r := &SynapseRouteReconciler{
		Client: fake.NewClientBuilder().WithScheme(proxyTestScheme(t)).
			WithObjects(proxy, &gc, &gw, &shadow, &ambiguous, &named, svcs[0], svcs[1],
				&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "apps"}}, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "edge"}}).
			WithStatusSubresource(&gwv1.GatewayClass{}, &gwv1.Gateway{}, &gwv1.HTTPRoute{}).Build(),
		ClusterDomain: "cluster.local", GatewayAPI: true, Recorder: events,
	}
	mustReconcileRoutes(t, r, proxy)
	var all []string
	for len(events.Events) > 0 {
		all = append(all, <-events.Events)
	}
	count := func(reason string, parts ...string) int {
		n := 0
		for _, e := range all {
			if !strings.Contains(e, "Warning "+reason+" ") {
				continue
			}
			ok := true
			for _, p := range parts {
				ok = ok && strings.Contains(e, p)
			}
			if ok {
				n++
			}
		}
		return n
	}
	if n := count("AnnotationShadowed", "X-A"); n != 1 {
		t.Errorf("AnnotationShadowed for X-A: %d events, want 1 (%q)", n, all)
	}
	if n := count("AnnotationShadowed", "x-b"); n != 1 {
		t.Errorf("AnnotationShadowed for x-b: %d events, want 1 (%q)", n, all)
	}
	if n := count("AnnotationShadowed", "X-C"); n != 0 {
		t.Errorf("AnnotationShadowed for X-C: %d events, want none", n)
	}
	if n := count("InvalidRedirectCode", "200"); n != 1 {
		t.Errorf("InvalidRedirectCode: %d events, want 1 (%q)", n, all)
	}
	if n := count("InvalidUpstreamTLS", "upstream-tls-verify"); n != 1 {
		t.Errorf("InvalidUpstreamTLS for verify: %d events, want 1 (%q)", n, all)
	}
	if n := count("InvalidUpstreamTLS", "upstream-tls-sni"); n != 1 {
		t.Errorf("InvalidUpstreamTLS for sni: %d events, want 1 (%q)", n, all)
	}
	// Both routes have two back-ends and no usable name of their own: a
	// refused sni leaves the name to the Service, as on an Ingress.
	if n := count("UpstreamTLSSNIAmbiguous"); n != 2 {
		t.Errorf("UpstreamTLSSNIAmbiguous: %d events, want 2 (%q)", n, all)
	}
	doc := parseV2(t, upstreamsOf(t, r, proxy))
	if r := onlyRoute(t, doc, "c.example.com"); r.Redirect == nil || r.Redirect.Status != 301 {
		t.Errorf("redirect is %+v, want 301 (the code 200 is refused)", r.Redirect)
	}
}

// A derived name Synapse cannot use is reported, and none is sent.
func TestProxyGateway_UnusableDerivedSNIIsReported(t *testing.T) {
	proxy := testProxy("edge", "edge")
	gw := gateway("edge", "web", httpListener("http", 80, "c.example.com"))
	gc := gwClass("edge", "edge", "edge")
	rt := annotatedRoute("r", "c.example.com", false, synKey+"backend-protocol", "HTTPS")
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "app"}}
	svc.Spec.ClusterIP = "10.0.0.1"
	events := record.NewFakeRecorder(32)
	r := &SynapseRouteReconciler{
		Client: fake.NewClientBuilder().WithScheme(proxyTestScheme(t)).
			WithObjects(proxy, &gc, &gw, &rt, svc, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "apps"}}, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "edge"}}).
			WithStatusSubresource(&gwv1.GatewayClass{}, &gwv1.Gateway{}, &gwv1.HTTPRoute{}).Build(),
		ClusterDomain: "123", GatewayAPI: true, Recorder: events,
	}
	mustReconcileRoutes(t, r, proxy)
	if got := eventsOf(events, "InvalidUpstreamTLS"); len(got) != 1 || !strings.Contains(got[0], "app.apps.svc.123") {
		t.Errorf("events: %q, want one InvalidUpstreamTLS naming the back-end", got)
	}
	if route := onlyRoute(t, parseV2(t, upstreamsOf(t, r, proxy)), "c.example.com"); route.UpstreamTLS != nil {
		t.Errorf("upstream_tls is %+v, want none", route.UpstreamTLS)
	}
}

// What the proxy writes for routes that carry these annotations, pinned.
func TestProxyGateway_HeaderRedirectAndTLSOutputIsPinned(t *testing.T) {
	w := newGwWorld()
	w.in.gateways = []gwv1.Gateway{gateway("edge", "web",
		httpListener("http", 80, "plain.example.com"), httpListener("http2", 80, "expr.example.com"),
		httpListener("http3", 80, "redir.example.com"), httpListener("http4", 80, "tls.example.com"))}
	shadowed := func(rule gwv1.HTTPRouteRule) gwv1.HTTPRouteRule {
		return withFilters(rule, reqFilter(gwv1.HTTPHeaderFilter{Set: []gwv1.HTTPHeader{hdr("X-Native", "n")}}),
			respFilter(gwv1.HTTPHeaderFilter{Set: []gwv1.HTTPHeader{hdr("X-Served-By", "n")}}))
	}
	w.in.routes = []gwv1.HTTPRoute{
		routeWith("plain.example.com", false, shadowed, synKey+"request-headers", "X-Native: a, X-Ann: a", synKey+"response-headers", "x-served-by: a, X-Ann: a"),
		routeWith("expr.example.com", true, shadowed, synKey+"request-headers", "X-Native: a, X-Ann: a", synKey+"response-headers", "x-served-by: a, X-Ann: a"),
		annotatedRoute("redir", "redir.example.com", false, synKey+"temporal-redirect", "https://new.example.com/", synKey+"temporal-redirect-code", "307"),
		annotatedRoute("tls", "tls.example.com", false, synKey+"backend-protocol", "HTTPS", synKey+"upstream-tls-verify", "false"),
	}
	m, _ := w.translate()
	rendered := renderUpstreamsV2(m)
	path := filepath.Join("testdata", "render", "proxy_gateway_header_annotations.yaml")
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
