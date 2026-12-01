package controllers

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"
)

const synKey = "synapse.gen0sec.com/"

// annotatedRoute is an HTTPRoute on host with the given annotations. Its rule
// is chosen by an expression when expr is true, and by its path otherwise.
func annotatedRoute(name, host string, expr bool, kv ...string) gwv1.HTTPRoute {
	m := prefix("/")
	if expr {
		m = onMethod("GET", m)
	}
	rt := httpRoute(name, []string{host}, to("app", m))
	if len(kv) > 0 {
		rt.Annotations = map[string]string{}
	}
	for i := 0; i+1 < len(kv); i += 2 {
		rt.Annotations[kv[i]] = kv[i+1]
	}
	return rt
}

// translated runs the translation of routes, each on a listener of its own
// host, and returns what it renders.
func translated(t *testing.T, routes ...gwv1.HTTPRoute) (v2File, gatewayStatuses) {
	t.Helper()
	w := newGwWorld()
	var listeners []gwv1.Listener
	seen := map[string]bool{}
	for _, rt := range routes {
		h := string(rt.Spec.Hostnames[0])
		if !seen[h] {
			seen[h] = true
			listeners = append(listeners, httpListener("l"+strings.ReplaceAll(h, ".", "-"), 80, h))
		}
	}
	w.in.gateways = []gwv1.Gateway{gateway("edge", "web", listeners...)}
	w.in.routes = routes
	m, st := w.translate()
	return parseV2(t, renderUpstreamsV2(m)), st
}

// onlyRoute is the one route of a host.
func onlyRoute(t *testing.T, doc v2File, host string) v2Route {
	t.Helper()
	if len(doc.Hosts[host].Paths) != 1 {
		t.Fatalf("%s has %d routes, want 1", host, len(doc.Hosts[host].Paths))
	}
	for _, r := range doc.Hosts[host].Paths {
		return r
	}
	return v2Route{}
}

// The connection annotations are read on an HTTPRoute of a SynapseProxy
// Gateway, whether its rule is chosen by its path or by an expression, in the
// forms an Ingress takes them in.
func TestProxyGateway_ConnectionAnnotations(t *testing.T) {
	nginx := "nginx.ingress.kubernetes.io/"
	cases := []struct {
		name string
		kv   []string
		want func(t *testing.T, r v2Route, expr bool)
	}{
		{"http2", []string{synKey + "http2", "true"}, func(t *testing.T, r v2Route, _ bool) {
			if r.HTTP2 == nil || !*r.HTTP2 {
				t.Errorf("http2_enabled is %v, want true", r.HTTP2)
			}
		}},
		{"force-https", []string{synKey + "force-https", "true"}, func(t *testing.T, r v2Route, _ bool) {
			if r.ForceHTTPS == nil || !*r.ForceHTTPS {
				t.Errorf("force_https is %v, want true", r.ForceHTTPS)
			}
		}},
		{"ssl-redirect", []string{synKey + "ssl-redirect", "true"}, func(t *testing.T, r v2Route, _ bool) {
			if r.ForceHTTPS == nil || !*r.ForceHTTPS {
				t.Errorf("force_https is %v, want true", r.ForceHTTPS)
			}
		}},
		{"nginx ssl-redirect", []string{nginx + "ssl-redirect", "true"}, func(t *testing.T, r v2Route, _ bool) {
			if r.ForceHTTPS == nil || !*r.ForceHTTPS {
				t.Errorf("force_https is %v, want true", r.ForceHTTPS)
			}
		}},
		{"disable-access-log", []string{synKey + "disable-access-log", "true"}, func(t *testing.T, r v2Route, _ bool) {
			if r.DisableAccessLog == nil || !*r.DisableAccessLog {
				t.Errorf("disable_access_log is %v, want true", r.DisableAccessLog)
			}
		}},
		{"proxy-body-size", []string{synKey + "proxy-body-size", "2m"}, func(t *testing.T, r v2Route, _ bool) {
			if r.MaxBodySize == nil || *r.MaxBodySize != 2<<20 {
				t.Errorf("max_body_size is %v, want %d", r.MaxBodySize, 2<<20)
			}
		}},
		{"nginx proxy-body-size", []string{nginx + "proxy-body-size", "1m"}, func(t *testing.T, r v2Route, _ bool) {
			if r.MaxBodySize == nil || *r.MaxBodySize != 1<<20 {
				t.Errorf("max_body_size is %v, want %d", r.MaxBodySize, 1<<20)
			}
		}},
		{"timeouts", []string{synKey + "connect-timeout", "3", synKey + "read-timeout", "40", synKey + "write-timeout", "50", synKey + "idle-timeout", "60"},
			func(t *testing.T, r v2Route, _ bool) {
				tm := r.Timeouts
				if tm.Connect == nil || *tm.Connect != 3 || tm.Read == nil || *tm.Read != 40 ||
					tm.Write == nil || *tm.Write != 50 || tm.Idle == nil || *tm.Idle != 60 {
					t.Errorf("timeouts are %+v, want 3, 40, 50, 60", tm)
				}
			}},
		{"one timeout", []string{synKey + "read-timeout", "7"}, func(t *testing.T, r v2Route, _ bool) {
			tm := r.Timeouts
			if tm.Read == nil || *tm.Read != 7 || tm.Connect != nil || tm.Write != nil || tm.Idle != nil {
				t.Errorf("timeouts are %+v, want read 7 only", tm)
			}
		}},
		{"healthcheck off", []string{synKey + "healthcheck", "false"}, func(t *testing.T, r v2Route, expr bool) {
			// Synapse does not probe a route chosen by an expression, and
			// refuses a file that says how to: nothing is written for it.
			if expr {
				if r.HealthCheck != nil {
					t.Errorf("health_check is %v, want it unwritten on an expression route", r.HealthCheck)
				}
			} else if r.HealthCheck == nil || r.HealthCheck.Type != "none" {
				t.Errorf("health_check is %v, want type none", r.HealthCheck)
			}
		}},
		{"garbage values are ignored", []string{synKey + "http2", "maybe", synKey + "read-timeout", "soon", synKey + "proxy-body-size", "big", synKey + "force-https", "yes please"},
			func(t *testing.T, r v2Route, _ bool) {
				if r.HTTP2 != nil || r.ForceHTTPS != nil || r.MaxBodySize != nil || r.Timeouts.Read != nil {
					t.Errorf("route is %+v, want none of the settings written", r)
				}
			}},
	}
	for _, tc := range cases {
		for _, expr := range []bool{false, true} {
			kind := "plain"
			if expr {
				kind = "expression"
			}
			t.Run(tc.name+"/"+kind, func(t *testing.T) {
				rt := annotatedRoute("r", "a.example.com", expr, tc.kv...)
				doc, st := translated(t, rt)
				tc.want(t, onlyRoute(t, doc, "a.example.com"), expr)
				if got := st.annotationRefused[types.NamespacedName{Namespace: "apps", Name: "r"}]; len(got) != 0 {
					t.Errorf("refused %q, want none", got)
				}
			})
		}
	}
}

// Another HTTPRoute on the same host does not take what a route sets, on
// either kind of route.
func TestProxyGateway_ConnectionAnnotationsDoNotLeak(t *testing.T) {
	loud := annotatedRoute("loud", "a.example.com", false,
		synKey+"http2", "true", synKey+"force-https", "true", synKey+"read-timeout", "9",
		synKey+"disable-access-log", "true", synKey+"proxy-body-size", "1m")
	quietPlain := httpRoute("quiet", []string{"a.example.com"}, to("app2", prefix("/other")))
	quietExpr := httpRoute("quietx", []string{"a.example.com"}, to("app3", onMethod("GET", prefix("/third"))))
	doc, _ := translated(t, loud, quietPlain, quietExpr)
	paths := doc.Hosts["a.example.com"].Paths
	if len(paths) != 3 {
		t.Fatalf("a.example.com has %d routes, want 3: %+v", len(paths), paths)
	}
	loudSeen := 0
	for key, r := range paths {
		// The loud route is the one that goes to app, 10.0.0.1.
		isLoud := strings.Contains(fmt.Sprint(r.Upstream, r.Upstreams), "10.0.0.1")
		if isLoud {
			loudSeen++
		}
		set := r.HTTP2 != nil || r.ForceHTTPS != nil || r.DisableAccessLog != nil || r.MaxBodySize != nil || r.Timeouts.Read != nil
		if set != isLoud {
			t.Errorf("route %q (%q): settings written is %t, want %t", key, r.MatchExpr, set, isLoud)
		}
	}
	if loudSeen != 1 {
		t.Errorf("found %d routes to app, want 1", loudSeen)
	}
}

// What an annotation says beats the proxy's routeDefaults, and a route that
// carries the connection annotations still takes the defaults it says
// nothing about.
func TestProxyGateway_ConnectionAnnotationsKeepRouteDefaults(t *testing.T) {
	w := newGwWorld()
	w.in.gateways = []gwv1.Gateway{gateway("edge", "web", httpListener("http", 80, "a.example.com"), httpListener("http2", 80, "b.example.com"))}
	plain := annotatedRoute("plain", "a.example.com", false, synKey+"http2", "true", synKey+"forwarded-for", "true")
	expr := annotatedRoute("expr", "b.example.com", true, synKey+"read-timeout", "5")
	w.in.routes = []gwv1.HTTPRoute{plain, expr}
	w.model.defaultForwardedFor, w.model.defaultCircuitBreaker = ptr(false), ptr(false)
	m, _ := w.translate()
	doc := parseV2(t, renderUpstreamsV2(m))
	a, b := onlyRoute(t, doc, "a.example.com"), onlyRoute(t, doc, "b.example.com")
	// Only false is written: true beats the default by leaving the key out.
	wantSwitches(t, "plain", a, nil, ptr(false))
	wantSwitches(t, "expression", b, ptr(false), ptr(false))
	if a.HTTP2 == nil || !*a.HTTP2 || b.Timeouts.Read == nil || *b.Timeouts.Read != 5 {
		t.Errorf("annotations are lost: http2 %v, read timeout %v", a.HTTP2, b.Timeouts.Read)
	}
}

// Three annotations ask for what an HTTPRoute says another way, or cannot
// carry. They are refused and named, and the route is served without them.
func TestProxyGateway_UnsupportedAnnotationsAreRefused(t *testing.T) {
	cases := []struct {
		name string
		kv   []string
		want string
	}{
		{"ssl-passthrough", []string{synKey + "ssl-passthrough", "true"}, "TLSRoute"},
		{"nginx ssl-passthrough", []string{"nginx.ingress.kubernetes.io/ssl-passthrough", "true"}, "TLSRoute"},
		{"server-alias", []string{synKey + "server-alias", "b.example.com"}, "spec.hostnames"},
		{"use-regex", []string{synKey + "use-regex", "true"}, "RegularExpression"},
	}
	for _, tc := range cases {
		for _, expr := range []bool{false, true} {
			t.Run(tc.name, func(t *testing.T) {
				rt := annotatedRoute("r", "a.example.com", expr, tc.kv...)
				doc, st := translated(t, rt)
				r := onlyRoute(t, doc, "a.example.com")
				if len(r.Upstreams)+len(r.Upstream) == 0 {
					t.Errorf("the route is not served: %+v", r)
				}
				got := st.annotationRefused[types.NamespacedName{Namespace: "apps", Name: "r"}]
				if len(got) != 1 || !strings.Contains(got[0], tc.want) || !strings.Contains(got[0], tc.kv[0][strings.LastIndex(tc.kv[0], "/")+1:]) {
					t.Errorf("refused is %q, want one entry that names %s", got, tc.want)
				}
			})
		}
	}
	// Switched off, or not there: nothing to refuse.
	for _, kv := range [][]string{
		{synKey + "ssl-passthrough", "false"},
		{synKey + "use-regex", "false"},
		{synKey + "ssl-passthrough", "garbage"},
		{synKey + "server-alias", ""},
	} {
		_, st := translated(t, annotatedRoute("r", "a.example.com", false, kv...))
		if got := st.annotationRefused[types.NamespacedName{Namespace: "apps", Name: "r"}]; len(got) != 0 {
			t.Errorf("%v: refused %q, want none", kv, got)
		}
	}
}

// The refusal reaches the HTTPRoute as an event when a proxy is reconciled,
// and a connection annotation of the route is written.
func TestProxyGateway_AnnotationsReachTheRouteAndItsEvents(t *testing.T) {
	proxy := testProxy("edge", "edge")
	rt := httpRoute("bad", []string{"c.example.com"}, to("app", prefix("/")))
	rt.Annotations = map[string]string{synKey + "use-regex": "true", synKey + "http2": "true"}
	gw := gateway("edge", "web", httpListener("http", 80, "c.example.com"))
	gc := gwClass("edge", "edge", "edge")
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "app"}}
	svc.Spec.ClusterIP = "10.0.0.1"
	events := record.NewFakeRecorder(32)
	r := &SynapseRouteReconciler{
		Client: fake.NewClientBuilder().WithScheme(proxyTestScheme(t)).
			WithObjects(proxy, &gc, &gw, &rt, svc, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "apps"}}, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "edge"}}).
			WithStatusSubresource(&gwv1.GatewayClass{}, &gwv1.Gateway{}, &gwv1.HTTPRoute{}).Build(),
		ClusterDomain: "cluster.local", GatewayAPI: true, Recorder: events,
	}
	mustReconcileRoutes(t, r, proxy)
	got := eventsOf(events, "AnnotationNotSupported")
	if len(got) != 1 || !strings.Contains(got[0], "Warning") || !strings.Contains(got[0], "use-regex") || !strings.Contains(got[0], "RegularExpression") {
		t.Errorf("events: %q, want one Warning AnnotationNotSupported naming use-regex and its HTTPRoute form", got)
	}
	doc := parseV2(t, upstreamsOf(t, r, proxy))
	if route := onlyRoute(t, doc, "c.example.com"); route.HTTP2 == nil || !*route.HTTP2 {
		t.Errorf("http2_enabled is %v, want true", route.HTTP2)
	}
}

// What the proxy writes for routes that carry the annotations, pinned.
func TestProxyGateway_AnnotationsOutputIsPinned(t *testing.T) {
	all := []string{
		synKey + "http2", "true", synKey + "force-https", "true", synKey + "healthcheck", "false",
		synKey + "disable-access-log", "true", synKey + "proxy-body-size", "5m",
		synKey + "connect-timeout", "2", synKey + "read-timeout", "30", synKey + "write-timeout", "30", synKey + "idle-timeout", "90",
	}
	w := newGwWorld()
	w.in.gateways = []gwv1.Gateway{gateway("edge", "web",
		httpListener("http", 80, "plain.example.com"), httpListener("http2", 80, "expr.example.com"), httpListener("http3", 80, "mixed.example.com"))}
	w.in.routes = []gwv1.HTTPRoute{
		annotatedRoute("plain", "plain.example.com", false, all...),
		annotatedRoute("expr", "expr.example.com", true, all...),
		annotatedRoute("loud", "mixed.example.com", false, synKey+"read-timeout", "9", synKey+"http2", "true"),
		httpRoute("quiet", []string{"mixed.example.com"}, to("app2", onMethod("POST", prefix("/post")))),
	}
	m, _ := w.translate()
	rendered := renderUpstreamsV2(m)
	path := filepath.Join("testdata", "render", "proxy_gateway_annotations.yaml")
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

// Two HTTPRoutes that claim the same match: the older is served, and the
// annotations of the newer, which is not, do not reach it.
func TestProxyGateway_ConnectionAnnotationsOfALosingRouteAreNotWritten(t *testing.T) {
	for _, expr := range []bool{false, true} {
		name := "plain"
		if expr {
			name = "expression"
		}
		t.Run(name, func(t *testing.T) {
			older := annotatedRoute("older", "a.example.com", expr)
			newer := annotatedRoute("newer", "a.example.com", expr, synKey+"force-https", "true", synKey+"read-timeout", "9")
			newer.CreationTimestamp = metav1.NewTime(older.CreationTimestamp.Add(time.Hour))
			// Listed newest first: the order they are given in does not decide.
			doc, _ := translated(t, newer, older)
			r := onlyRoute(t, doc, "a.example.com")
			if r.ForceHTTPS != nil || r.Timeouts.Read != nil {
				t.Errorf("route is %+v, want the losing route's annotations unwritten", r)
			}
		})
	}
}

// A rule with a native timeout is not served, so a timeout annotation has
// nothing to be written to, or to shadow.
func TestProxyGateway_TimeoutAnnotationNeverMeetsANativeTimeout(t *testing.T) {
	for _, expr := range []bool{false, true} {
		name := "plain"
		if expr {
			name = "expression"
		}
		t.Run(name, func(t *testing.T) {
			rt := annotatedRoute("r", "a.example.com", expr, synKey+"read-timeout", "9")
			rt.Spec.Rules[0].Timeouts = &gwv1.HTTPRouteTimeouts{Request: ptr(gwv1.Duration("5s"))}
			doc, _ := translated(t, rt)
			for key, r := range doc.Hosts["a.example.com"].Paths {
				t.Errorf("route %q is served: %+v, want the rule refused", key, r)
			}
		})
	}
}
