package controllers

import (
	"strings"
	"testing"

	gwv1 "sigs.k8s.io/gateway-api/apis/v1"
)

func TestParseAnnotations_RouteSwitches(t *testing.T) {
	const syn = annPrefix
	cases := []struct {
		name           string
		ann            map[string]string
		forwardedFor   *bool
		circuitBreaker *bool
		refused        []string
	}{
		{"nothing", map[string]string{}, nil, nil, nil},
		{"false", map[string]string{syn + "forwarded-for": "false", syn + "circuit-breaker": "false"}, ptr(false), ptr(false), nil},
		{"true", map[string]string{syn + "forwarded-for": "true", syn + "circuit-breaker": "true"}, ptr(true), ptr(true), nil},
		{"case and space", map[string]string{syn + "forwarded-for": " FALSE ", syn + "circuit-breaker": "\tFalse\n"}, ptr(false), ptr(false), nil},
		{"one switch leaves the other", map[string]string{syn + "forwarded-for": "false"}, ptr(false), nil, nil},
		{"garbage forwarded-for", map[string]string{syn + "forwarded-for": "off"}, nil, nil, []string{syn + "forwarded-for"}},
		{"garbage circuit-breaker", map[string]string{syn + "circuit-breaker": ""}, nil, nil, []string{syn + "circuit-breaker"}},
		{"one bad value leaves the other", map[string]string{syn + "forwarded-for": "false", syn + "circuit-breaker": "no"}, ptr(false), nil, []string{syn + "circuit-breaker"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := parseAnnotations(tc.ann)
			if (got.forwardedFor == nil) != (tc.forwardedFor == nil) || (got.forwardedFor != nil && *got.forwardedFor != *tc.forwardedFor) {
				t.Errorf("forwardedFor is %v, want %v", got.forwardedFor, tc.forwardedFor)
			}
			if (got.circuitBreaker == nil) != (tc.circuitBreaker == nil) || (got.circuitBreaker != nil && *got.circuitBreaker != *tc.circuitBreaker) {
				t.Errorf("circuitBreaker is %v, want %v", got.circuitBreaker, tc.circuitBreaker)
			}
			if len(got.routeSwitchRefused) != len(tc.refused) {
				t.Fatalf("refused is %q, want one entry for each of %q", got.routeSwitchRefused, tc.refused)
			}
			for i, key := range tc.refused {
				if !strings.Contains(got.routeSwitchRefused[i], key) {
					t.Errorf("refused[%d] is %q, want it to name %q", i, got.routeSwitchRefused[i], key)
				}
			}
		})
	}
}

// Only false is written: Synapse's RawRoute refuses unknown keys, and true is
// what it does anyway.
func TestRenderUpstreamsV2_RouteSwitchesAreWrittenOnlyAsFalse(t *testing.T) {
	servers := []backend{{addr: "10.0.0.1:80"}}
	routes, _ := v2Routes(t, func(m *renderModel) {
		m.addRoute("h.example.com", "/unset", servers, annSettings{}, nil, nil)
		m.addRoute("h.example.com", "/true", servers, annSettings{forwardedFor: ptr(true), circuitBreaker: ptr(true)}, nil, nil)
		m.addRoute("h.example.com", "/false", servers, annSettings{forwardedFor: ptr(false), circuitBreaker: ptr(false)}, nil, nil)
		m.addRoute("h.example.com", "/xff", servers, annSettings{forwardedFor: ptr(false)}, nil, nil)
		m.addRegexRoute("h.example.com", "/v[0-9]+", servers, annSettings{circuitBreaker: ptr(false)}, nil, nil)
	})
	check := func(key string, ff, cb *bool) {
		t.Helper()
		r, ok := routes[key]
		if !ok {
			t.Fatalf("no route %q in %v", key, routes)
		}
		if (r.ForwardedFor == nil) != (ff == nil) || (ff != nil && *r.ForwardedFor != *ff) {
			t.Errorf("route %q: forwarded_for is %v, want %v", key, r.ForwardedFor, ff)
		}
		if (r.CircuitBreaker == nil) != (cb == nil) || (cb != nil && *r.CircuitBreaker != *cb) {
			t.Errorf("route %q: circuit_breaker is %v, want %v", key, r.CircuitBreaker, cb)
		}
	}
	check("/unset", nil, nil)
	check("/true", nil, nil)
	check("/false", ptr(false), ptr(false))
	check("/xff", ptr(false), nil)
	check(regexRouteKey("/v[0-9]+"), nil, ptr(false))
}

func TestRender_RouteSwitchesApplyOnlyToTheirIngress(t *testing.T) {
	off := annotated(ingressIn("zzz", "off", "off.example.com", "/"), "forwarded-for", " False ", "circuit-breaker", "FALSE")
	rx := annotated(ingressIn("zzz", "rx", "rx.example.com", "/v[0-9]+"), "use-regex", "true", "forwarded-for", "false")
	control := ingressIn("zzz", "control", "control.example.com", "/")
	on := annotated(ingressIn("zzz", "on", "on.example.com", "/"), "forwarded-for", "true", "circuit-breaker", "true")
	rendered, events := renderIngressesWith(t, "cluster.local", off, rx, control, on)
	doc := parseV2(t, rendered)

	got := doc.Hosts["off.example.com"].Paths["/"]
	if got.ForwardedFor == nil || *got.ForwardedFor || got.CircuitBreaker == nil || *got.CircuitBreaker {
		t.Errorf("annotated route: forwarded_for %v, circuit_breaker %v, want both false\n%s", got.ForwardedFor, got.CircuitBreaker, rendered)
	}
	for key, route := range doc.Hosts["rx.example.com"].Paths {
		if route.ForwardedFor == nil || *route.ForwardedFor || route.CircuitBreaker != nil {
			t.Errorf("regex route %q: forwarded_for %v, circuit_breaker %v\n%s", key, route.ForwardedFor, route.CircuitBreaker, rendered)
		}
	}
	for _, host := range []string{"control.example.com", "on.example.com"} {
		route := doc.Hosts[host].Paths["/"]
		if route.ForwardedFor != nil || route.CircuitBreaker != nil {
			t.Errorf("%s: forwarded_for %v, circuit_breaker %v, want neither written", host, route.ForwardedFor, route.CircuitBreaker)
		}
	}
	if w := eventsOf(events, "InvalidRouteSetting"); len(w) != 0 {
		t.Errorf("events: %v, want none", w)
	}
}

func TestRender_AGarbageRouteSwitchIsRefusedAndKeepsTheDefault(t *testing.T) {
	bad := annotated(ingressIn("zzz", "bad", "bad.example.com", "/"), "forwarded-for", "off", "circuit-breaker", "false")
	other := annotated(ingressIn("zzz", "other", "other.example.com", "/"), "circuit-breaker", "false")
	rendered, events := renderIngressesWith(t, "cluster.local", bad, other)
	doc := parseV2(t, rendered)

	got := doc.Hosts["bad.example.com"].Paths["/"]
	if got.ForwardedFor != nil {
		t.Errorf("forwarded_for is %v, want it unset", *got.ForwardedFor)
	}
	if got.CircuitBreaker == nil || *got.CircuitBreaker {
		t.Errorf("circuit_breaker is %v, want false: the good value stays", got.CircuitBreaker)
	}
	if o := doc.Hosts["other.example.com"].Paths["/"]; o.CircuitBreaker == nil || *o.CircuitBreaker {
		t.Errorf("sibling circuit_breaker is %v, want false", o.CircuitBreaker)
	}
	w := eventsOf(events, "InvalidRouteSetting")
	if len(w) != 1 || !strings.Contains(w[0], "Warning") || !strings.Contains(w[0], "forwarded-for") || !strings.Contains(w[0], `"off"`) {
		t.Errorf("events: %v, want one Warning InvalidRouteSetting naming the annotation and value", w)
	}
}

// A passthrough host terminates nothing and an ACME solver route is the
// operator's own: neither takes the switches.
func TestRender_PassthroughAndSolverRoutesTakeNoSwitches(t *testing.T) {
	pt := annotated(ingressIn("zzz", "pt", "pt.example.com", "/"),
		"ssl-passthrough", "true", "forwarded-for", "false", "circuit-breaker", "false")
	rendered, _ := renderIngressesWith(t, "cluster.local", pt)
	parseV2(t, rendered)
	if strings.Contains(rendered, "forwarded_for") || strings.Contains(rendered, "circuit_breaker") {
		t.Errorf("a passthrough host says a switch:\n%s", rendered)
	}
	paths := map[string]*routeCfg{"/": {servers: []backend{{addr: "10.0.0.1:80"}}, forwardedFor: ptr(false), circuitBreaker: ptr(false)}}
	for key, rc := range solverRoutesFor(paths, map[string]string{"/.well-known/acme-challenge/x": "10.0.0.9:8089"}) {
		if rc.forwardedFor != nil || rc.circuitBreaker != nil {
			t.Errorf("solver route %q carries a switch", key)
		}
	}
}

func TestRender_TheOlderModesHTTPRouteTakesTheRouteSwitches(t *testing.T) {
	one := []gwv1.HTTPRouteRule{{BackendRefs: []gwv1.HTTPBackendRef{backendRef("", "api")}}}
	t.Run("false is written", func(t *testing.T) {
		ann := map[string]string{annPrefix + "forwarded-for": "false", annPrefix + "circuit-breaker": "False"}
		rendered, events := renderOlderModeGateway(t, olderModeGateway(one, ann))
		got := parseV2(t, rendered).Hosts["gw.example.com"].Paths["/"]
		if got.ForwardedFor == nil || *got.ForwardedFor || got.CircuitBreaker == nil || *got.CircuitBreaker {
			t.Errorf("forwarded_for %v, circuit_breaker %v, want both false\n%s", got.ForwardedFor, got.CircuitBreaker, rendered)
		}
		if w := eventsOf(events, "InvalidRouteSetting"); len(w) != 0 {
			t.Errorf("events: %v", w)
		}
	})
	t.Run("garbage warns on the route", func(t *testing.T) {
		ann := map[string]string{annPrefix + "forwarded-for": "nope"}
		rendered, events := renderOlderModeGateway(t, olderModeGateway(one, ann))
		got := parseV2(t, rendered).Hosts["gw.example.com"].Paths["/"]
		if got.ForwardedFor != nil {
			t.Errorf("forwarded_for is %v, want it unset", *got.ForwardedFor)
		}
		if w := eventsOf(events, "InvalidRouteSetting"); len(w) != 1 || !strings.Contains(w[0], "Warning") {
			t.Errorf("events: %v, want one Warning InvalidRouteSetting", w)
		}
	})
}

// Ingresses are rendered in the order of namespace and name, and the first to
// claim a host and path keeps it.
func TestRender_RouteSwitchesOnASharedHost(t *testing.T) {
	const host = "h.example.com"
	t.Run("a switch stays on the paths of its own Ingress", func(t *testing.T) {
		a := annotated(ingressIn("zzz", "a", host, "/a"), "forwarded-for", "false", "circuit-breaker", "false")
		b := ingressIn("zzz", "b", host, "/b")
		rendered, _ := renderIngressesWith(t, "cluster.local", a, b)
		paths := parseV2(t, rendered).Hosts[host].Paths
		if r := paths["/a"]; r.ForwardedFor == nil || *r.ForwardedFor || r.CircuitBreaker == nil || *r.CircuitBreaker {
			t.Errorf("/a: forwarded_for %v, circuit_breaker %v, want both false\n%s", r.ForwardedFor, r.CircuitBreaker, rendered)
		}
		if r, ok := paths["/b"]; !ok || r.ForwardedFor != nil || r.CircuitBreaker != nil {
			t.Errorf("/b: present %v, forwarded_for %v, circuit_breaker %v, want a route with neither\n%s", ok, r.ForwardedFor, r.CircuitBreaker, rendered)
		}
	})
	t.Run("the first writer of a path keeps its settings", func(t *testing.T) {
		first := annotated(ingressIn("zzz", "a", host, "/"), "forwarded-for", "false")
		second := annotated(ingressIn("zzz", "b", host, "/"), "circuit-breaker", "false")
		rendered, _ := renderIngressesWith(t, "cluster.local", second, first)
		r := parseV2(t, rendered).Hosts[host].Paths["/"]
		if r.ForwardedFor == nil || *r.ForwardedFor {
			t.Errorf("forwarded_for is %v, want false from the first writer\n%s", r.ForwardedFor, rendered)
		}
		if r.CircuitBreaker != nil {
			t.Errorf("circuit_breaker is %v: the losing Ingress wrote a switch\n%s", *r.CircuitBreaker, rendered)
		}
	})
}
