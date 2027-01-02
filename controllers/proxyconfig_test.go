package controllers

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/yaml"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

var updateGolden = flag.Bool("update-golden", false, "rewrite the files under testdata/proxyconfig from the current output")

// proxyForConfig is a SynapseProxy with the smallest spec the API accepts.
func proxyForConfig(mutate ...func(*synapsev1alpha1.SynapseProxySpec)) *synapsev1alpha1.SynapseProxy {
	p := &synapsev1alpha1.SynapseProxy{
		ObjectMeta: metav1.ObjectMeta{Name: "edge", Namespace: "synapse-os"},
		Spec: synapsev1alpha1.SynapseProxySpec{
			Image:     "example.test/synapse:1.0.0",
			Listeners: []synapsev1alpha1.Listener{{Name: "http", Port: 80, Protocol: "HTTP"}},
		},
	}
	for _, m := range mutate {
		m(&p.Spec)
	}
	return p
}

func rawConfig(json string) func(*synapsev1alpha1.SynapseProxySpec) {
	return func(s *synapsev1alpha1.SynapseProxySpec) {
		s.Config = &runtime.RawExtension{Raw: []byte(json)}
	}
}

func renderOK(t *testing.T, in ProxyConfigInput) ProxyConfigOutput {
	t.Helper()
	out, errs := RenderProxyConfig(in)
	if len(errs) > 0 {
		t.Fatalf("render: %v", errs.ToAggregate())
	}
	if len(out.YAML) == 0 || out.Hash == "" {
		t.Fatalf("render returned no config (yaml %d bytes, hash %q)", len(out.YAML), out.Hash)
	}
	return out
}

// renderedTree parses the output the way Synapse would see it.
func renderedTree(t *testing.T, in ProxyConfigInput) map[string]any {
	t.Helper()
	var tree map[string]any
	if err := yaml.Unmarshal(renderOK(t, in).YAML, &tree); err != nil {
		t.Fatalf("output is not YAML: %v", err)
	}
	return tree
}

func at(tree map[string]any, path string) (any, bool) {
	var cur any = tree
	for _, key := range strings.Split(path, ".") {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		if cur, ok = m[key]; !ok {
			return nil, false
		}
	}
	return cur, true
}

func wantAt(t *testing.T, tree map[string]any, path string, want any) {
	t.Helper()
	got, ok := at(tree, path)
	if !ok {
		t.Errorf("%s: absent, want %v", path, want)
		return
	}
	if got != want {
		t.Errorf("%s = %v (%T), want %v (%T)", path, got, got, want, want)
	}
}

func wantAbsent(t *testing.T, tree map[string]any, path string) {
	t.Helper()
	if got, ok := at(tree, path); ok {
		t.Errorf("%s = %v, want it absent", path, got)
	}
}

// errorAt reports whether errs holds an error of the given type at path.
func errorAt(errs field.ErrorList, typ field.ErrorType, path string) bool {
	return slices.ContainsFunc(errs, func(e *field.Error) bool { return e.Type == typ && e.Field == path })
}

func TestRenderProxyConfig_Golden(t *testing.T) {
	cases := map[string]ProxyConfigInput{
		"minimal": {Proxy: proxyForConfig()},
		"typed-fields": {
			APIKey: "k-123",
			Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
				s.Listeners = []synapsev1alpha1.Listener{
					{Name: "http", Port: 80, Protocol: "HTTP"},
					{Name: "https", Port: 443, Protocol: "TLS"},
				}
				s.TLS = &synapsev1alpha1.TLSSpec{Grade: "high"}
				s.TrustedProxies = []string{"10.0.0.0/8", "fd00::/8"}
				s.Logging = &synapsev1alpha1.LoggingSpec{Level: "debug"}
				s.Platform = &synapsev1alpha1.PlatformSpec{
					APIKeySecretRef: &synapsev1alpha1.SecretKeyReference{Name: "synapse-credentials", Key: "API_KEY"},
				}
			}),
		},
		"raw-config": {Proxy: proxyForConfig(rawConfig(`{
			"proxy": {"h2c": false, "redis": {"prefix": "edge"}, "max_downstream_connections": 20000},
			"telemetry": {"enabled": true, "otlp": {"endpoint": "http://collector:4317"}},
			"daemon": {"working_directory": null}
		}`))},
		"listener-tcp-mss": {Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
			mss := int32(1360)
			s.Listeners = []synapsev1alpha1.Listener{
				{Name: "http", Port: 80, Protocol: "HTTP"},
				{Name: "https", Port: 443, Protocol: "TLS", TCPMSS: &mss},
			}
		})},
		"otlp": {
			Proxy:       proxyForConfig(proxyOTLP(synapsev1alpha1.OTLPHeader{Name: "x-tenant", Value: "blue"}, secretHeader("authorization", "otlp"))),
			OTLPSecrets: map[string]string{"authorization": "Bearer t-1\n"},
		},
		"captcha": {
			Proxy:          proxyForConfig(proxyCaptcha()),
			CaptchaSecrets: ProxyCaptchaSecrets{SiteKey: captchaSite, SecretKey: captchaSecret, JWTSecret: captchaJWT + "\n"},
		},
		"tags": {Proxy: proxyForConfig(proxyWithTags([]string{"web-*", "db"}, []string{"canary"}))},
		"server": {Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
			threads, ws, pool, tasks := intstr.FromInt32(8), false, int32(512), int32(4)
			s.Server = &synapsev1alpha1.ProxyServerSpec{
				Threads: &threads, WorkStealing: &ws, UpstreamKeepalivePoolSize: &pool, ListenerTasksPerFD: &tasks,
			}
		})},
		"snippet": {
			Proxy:              proxyForConfig(withProxySnippet("access-snips", "flow-snips", []string{"a.lua", "b.lua"}, []string{"f.lua"})),
			AccessSnippetFiles: []string{"axon.access.0.a.0123456789ab.lua", "axon.access.1.b.ba9876543210.lua"},
			FlowSnippetFiles:   []string{"axon.flow.0.f.00ff00ff00ff.lua"},
		},
		// Values that a careless YAML round trip would change.
		"scalars-survive": {Proxy: proxyForConfig(rawConfig(`{
			"proxy": {"tunnel_max_bytes": 18446744073709551615, "tunnel_max_lifetime_secs": 9007199254740993},
			"telemetry": {"resource": {"attributes": {"a": "yes", "b": "null", "c": "1e3", "d": "0x10", "e": "007", "f": ""}}}
		}`))},
	}
	for name, in := range cases {
		t.Run(name, func(t *testing.T) {
			got := renderOK(t, in).YAML
			path := filepath.Join("testdata", "proxyconfig", name+".yaml")
			if *updateGolden {
				if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, got, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			want, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("%v (run with -update-golden to create it)", err)
			}
			if string(got) != string(want) {
				t.Errorf("output differs from %s (run with -update-golden if the change is intended)\n--- got ---\n%s--- want ---\n%s", path, got, want)
			}
		})
	}
}

// spec.config is JSON by the time the operator sees it, and config.yaml is
// YAML. Nothing may change meaning on the way: not a 64-bit limit, and not a
// string that YAML would read as something else.
func TestRenderProxyConfig_ScalarsKeepTheirValueAndType(t *testing.T) {
	in := ProxyConfigInput{Proxy: proxyForConfig(rawConfig(`{
		"proxy": {"tunnel_max_bytes": 18446744073709551615, "tunnel_max_lifetime_secs": 9007199254740993},
		"telemetry": {"resource": {"attributes": {"a": "yes", "b": "null", "c": "1e3", "d": "0x10", "e": "007", "f": ""}}}
	}`))}

	text := string(renderOK(t, in).YAML)
	for _, line := range []string{"tunnel_max_bytes: 18446744073709551615\n", "tunnel_max_lifetime_secs: 9007199254740993\n"} {
		if !strings.Contains(text, line) {
			t.Errorf("output lacks %q:\n%s", line, text)
		}
	}

	tree := renderedTree(t, in)
	for key, want := range map[string]string{"a": "yes", "b": "null", "c": "1e3", "d": "0x10", "e": "007", "f": ""} {
		wantAt(t, tree, "telemetry.resource.attributes."+key, want)
	}
}

// Without these the pod the operator builds does not work: the mounts, the
// ports and the probes all assume them.
func TestRenderProxyConfig_SetsTheKeysThePodDependsOn(t *testing.T) {
	tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
		s.Listeners = []synapsev1alpha1.Listener{
			{Name: "web", Port: 8080, Protocol: "HTTP"},
			{Name: "secure", Port: 8443, Protocol: "TLS"},
			{Name: "http", Port: 80, Protocol: "HTTP"},
		}
	})})

	wantAt(t, tree, "mode", "proxy")
	wantAt(t, tree, "daemon.enabled", false)
	wantAt(t, tree, "proxy.certificates", "/etc/synapse/certs")
	wantAt(t, tree, "proxy.upstream.conf", "/etc/synapse/upstreams/upstreams.yaml")
	// Certificates come from the mounted Secret. The built-in ACME client is
	// off by default in Synapse, so the section is not rendered at all.
	wantAbsent(t, tree, "proxy.acme")
	wantAt(t, tree, "proxy.internal_services.enabled", true)
	wantAbsent(t, tree, "proxy.address_http")
	wantAbsent(t, tree, "proxy.address_tls")

	// In spec order: a redirect to HTTPS targets the first TLS listener.
	got, _ := at(tree, "proxy.listeners")
	want := []any{
		map[string]any{"name": "web", "address": "0.0.0.0:8080", "mode": "http"},
		map[string]any{"name": "secure", "address": "0.0.0.0:8443", "mode": "tls"},
		map[string]any{"name": "http", "address": "0.0.0.0:80", "mode": "http"},
	}
	gotYAML, _ := yaml.Marshal(got)
	wantYAML, _ := yaml.Marshal(want)
	if string(gotYAML) != string(wantYAML) {
		t.Errorf("proxy.listeners =\n%s\nwant\n%s", gotYAML, wantYAML)
	}
}

func TestRenderProxyConfig_TypedFields(t *testing.T) {
	t.Run("unset fields leave Synapse's defaults alone", func(t *testing.T) {
		tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig()})
		wantAbsent(t, tree, "proxy.tls_grade")
		wantAbsent(t, tree, "proxy.trusted_proxies")
		wantAbsent(t, tree, "logging.level")
		wantAbsent(t, tree, "platform.api_key")
	})

	// An empty string is not "the default" to Synapse; it is a value.
	t.Run("a section given but left empty renders nothing", func(t *testing.T) {
		tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
			s.TLS = &synapsev1alpha1.TLSSpec{}
			s.Logging = &synapsev1alpha1.LoggingSpec{}
			s.Platform = &synapsev1alpha1.PlatformSpec{}
			s.TrustedProxies = []string{}
		})})
		wantAbsent(t, tree, "proxy.tls_grade")
		wantAbsent(t, tree, "proxy.trusted_proxies")
		wantAbsent(t, tree, "logging.level")
		wantAbsent(t, tree, "platform.api_key")
	})

	t.Run("set fields are rendered", func(t *testing.T) {
		tree := renderedTree(t, ProxyConfigInput{
			APIKey: "k-123",
			Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
				s.TLS = &synapsev1alpha1.TLSSpec{Grade: "high"}
				s.TrustedProxies = []string{"10.0.0.0/8", "192.0.2.7"}
				s.Logging = &synapsev1alpha1.LoggingSpec{Level: "debug"}
				s.Platform = &synapsev1alpha1.PlatformSpec{
					APIKeySecretRef: &synapsev1alpha1.SecretKeyReference{Name: "creds", Key: "API_KEY"},
				}
			}),
		})
		wantAt(t, tree, "proxy.tls_grade", "high")
		wantAt(t, tree, "logging.level", "debug")
		wantAt(t, tree, "platform.api_key", "k-123")
		got, _ := at(tree, "proxy.trusted_proxies")
		if list, ok := got.([]any); !ok || len(list) != 2 || list[0] != "10.0.0.0/8" || list[1] != "192.0.2.7" {
			t.Errorf("proxy.trusted_proxies = %v", got)
		}
	})

	t.Run("listener tcpMSS is rendered only where set", func(t *testing.T) {
		mss := int32(1360)
		tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
			s.Listeners = []synapsev1alpha1.Listener{
				{Name: "http", Port: 80, Protocol: "HTTP"},
				{Name: "https", Port: 443, Protocol: "TLS", TCPMSS: &mss},
			}
		})})
		got, _ := at(tree, "proxy.listeners")
		list, ok := got.([]any)
		if !ok || len(list) != 2 {
			t.Fatalf("proxy.listeners = %v", got)
		}
		plain, _ := list[0].(map[string]any)
		if _, has := plain["tcp_mss"]; has {
			t.Errorf("listener without tcpMSS renders tcp_mss = %v", plain["tcp_mss"])
		}
		clamped, _ := list[1].(map[string]any)
		if fmt.Sprint(clamped["tcp_mss"]) != "1360" {
			t.Errorf("tcp_mss = %v (%T), want 1360", clamped["tcp_mss"], clamped["tcp_mss"])
		}
	})

	t.Run("proxyProtocol is rendered", func(t *testing.T) {
		timeout := int32(2500)
		tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
			s.ProxyProtocol = &synapsev1alpha1.ProxyProtocolSpec{Enabled: true, TimeoutMs: &timeout}
		})})
		wantAt(t, tree, "proxy.protocol.enabled", true)
		got, _ := at(tree, "proxy.protocol.timeout_ms")
		if fmt.Sprint(got) != "2500" {
			t.Errorf("proxy.protocol.timeout_ms = %v", got)
		}
	})

	t.Run("proxyProtocol without a timeout leaves Synapse's default", func(t *testing.T) {
		tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
			s.ProxyProtocol = &synapsev1alpha1.ProxyProtocolSpec{Enabled: true}
		})})
		wantAt(t, tree, "proxy.protocol.enabled", true)
		wantAbsent(t, tree, "proxy.protocol.timeout_ms")
	})

	t.Run("proxyProtocol switched off says so and takes no timeout", func(t *testing.T) {
		timeout := int32(2500)
		tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
			s.ProxyProtocol = &synapsev1alpha1.ProxyProtocolSpec{Enabled: false, TimeoutMs: &timeout}
		})})
		wantAt(t, tree, "proxy.protocol.enabled", false)
		wantAbsent(t, tree, "proxy.protocol.timeout_ms")
	})

	t.Run("trustedSources unset renders no trusted_sources", func(t *testing.T) {
		tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
			s.ProxyProtocol = &synapsev1alpha1.ProxyProtocolSpec{Enabled: true}
		})})
		wantAbsent(t, tree, "proxy.protocol.trusted_sources")
	})

	t.Run("trustedSources is rendered", func(t *testing.T) {
		tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
			s.ProxyProtocol = &synapsev1alpha1.ProxyProtocolSpec{Enabled: true, TrustedSources: []string{"10.0.0.0/8", "192.0.2.7", "fd00::/8"}}
		})})
		got, _ := at(tree, "proxy.protocol.trusted_sources")
		if fmt.Sprint(got) != "[10.0.0.0/8 192.0.2.7 fd00::/8]" {
			t.Errorf("proxy.protocol.trusted_sources = %v", got)
		}
	})

	t.Run("a bad trustedSources entry is refused", func(t *testing.T) {
		_, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
			s.ProxyProtocol = &synapsev1alpha1.ProxyProtocolSpec{Enabled: true,
				TrustedSources: []string{"10.0.0.0/8", "10.0.0.0/33", "lb.example.test", "fe80::1%eth0"}}
		})})
		for _, path := range []string{"spec.proxyProtocol.trustedSources[1]", "spec.proxyProtocol.trustedSources[2]", "spec.proxyProtocol.trustedSources[3]"} {
			if !errorAt(errs, field.ErrorTypeInvalid, path) {
				t.Errorf("no Invalid error at %s; got %v", path, errs)
			}
		}
		if len(errs) != 3 {
			t.Errorf("%d errors, want 3: %v", len(errs), errs)
		}
	})

	t.Run("trustedSources without enabled is refused", func(t *testing.T) {
		_, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
			s.ProxyProtocol = &synapsev1alpha1.ProxyProtocolSpec{Enabled: false, TrustedSources: []string{"10.0.0.0/8"}}
		})})
		if !errorAt(errs, field.ErrorTypeForbidden, "spec.proxyProtocol.trustedSources") {
			t.Errorf("got %v, want a Forbidden error at spec.proxyProtocol.trustedSources", errs)
		}
	})

	t.Run("the raw trusted_sources key is refused", func(t *testing.T) {
		_, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(rawConfig(`{"proxy":{"protocol":{"trusted_sources":["10.0.0.0/8"]}}}`))})
		if !errorAt(errs, field.ErrorTypeForbidden, "spec.config.proxy.protocol") {
			t.Errorf("got %v, want a Forbidden error at spec.config.proxy.protocol", errs)
		}
	})

	t.Run("clientIPHeader unset renders no client_ip_header", func(t *testing.T) {
		tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig()})
		wantAbsent(t, tree, "proxy.client_ip_header")
	})

	t.Run("clientIPHeader is rendered as written", func(t *testing.T) {
		for _, name := range []string{"CF-Connecting-IP", "x-real-ip", "X_Edge.Addr~1", "A0z9!#$%&'*+-.^_`|~"} {
			tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
				s.ClientIPHeader = name
			})})
			wantAt(t, tree, "proxy.client_ip_header", name)
		}
	})

	t.Run("a bad clientIPHeader is refused", func(t *testing.T) {
		for _, name := range []string{"x-forwarded-for", "X-Forwarded-For", "X-FORWARDED-FOR", "not a header", "bad:name", "caf\u00e9", "a/b", "a,b", "(x)", "a\"b", "a\\b", "a;b", "a@b", "a[b", "a]b", "a{b", "a}b", "a<b", "a>b", "a=b", "a?b", "a\nb", "a\tb", "a\x00b"} {
			_, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
				s.ClientIPHeader = name
			})})
			if !errorAt(errs, field.ErrorTypeInvalid, "spec.clientIPHeader") || len(errs) != 1 {
				t.Errorf("%q: got %v, want one Invalid error at spec.clientIPHeader", name, errs)
			}
		}
	})

	t.Run("the raw client_ip_header key is refused", func(t *testing.T) {
		_, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(rawConfig(`{"proxy":{"client_ip_header":"X-Real-IP"}}`))})
		if !errorAt(errs, field.ErrorTypeForbidden, "spec.config.proxy.client_ip_header") {
			t.Errorf("got %v, want a Forbidden error at spec.config.proxy.client_ip_header", errs)
		}
	})

	t.Run("tlsHandshakeTimeoutMs unset renders nothing", func(t *testing.T) {
		tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig()})
		wantAbsent(t, tree, "proxy.tls_handshake_timeout_ms")
	})

	t.Run("tlsHandshakeTimeoutMs is rendered inside Synapse's bounds", func(t *testing.T) {
		for _, ms := range []int32{100, 10000, 60000} {
			tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
				s.TLSHandshakeTimeoutMs = &ms
			})})
			wantAt(t, tree, "proxy.tls_handshake_timeout_ms", float64(ms))
		}
	})

	t.Run("tlsHandshakeTimeoutMs outside 100..60000 is refused", func(t *testing.T) {
		for _, ms := range []int32{-1, 0, 99, 60001} {
			_, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
				s.TLSHandshakeTimeoutMs = &ms
			})})
			if !errorAt(errs, field.ErrorTypeInvalid, "spec.tlsHandshakeTimeoutMs") || len(errs) != 1 {
				t.Errorf("%d: got %v, want one Invalid error at spec.tlsHandshakeTimeoutMs", ms, errs)
			}
		}
	})

	t.Run("unset logging fields render no logging keys beyond level", func(t *testing.T) {
		tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
			s.Logging = &synapsev1alpha1.LoggingSpec{Level: "info"}
		})})
		wantAbsent(t, tree, "logging.redact_query_params")
		wantAbsent(t, tree, "logging.access_log")
	})

	t.Run("redactQueryParams is tri-state", func(t *testing.T) {
		withList := func(list *[]string) map[string]any {
			return renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
				s.Logging = &synapsev1alpha1.LoggingSpec{RedactQueryParams: list}
			})})
		}
		wantAbsent(t, withList(nil), "logging.redact_query_params")

		empty := []string{}
		got, ok := at(withList(&empty), "logging.redact_query_params")
		if list, isList := got.([]any); !ok || !isList || len(list) != 0 {
			t.Errorf("empty list: logging.redact_query_params = %#v (present %v), want []", got, ok)
		}

		names := []string{"api_key", "X-Session"}
		got, _ = at(withList(&names), "logging.redact_query_params")
		if !reflect.DeepEqual(got, []any{"api_key", "X-Session"}) {
			t.Errorf("logging.redact_query_params = %#v, want the entries as written", got)
		}
	})

	t.Run("a blank redactQueryParams entry is refused", func(t *testing.T) {
		for _, entry := range []string{"", " ", "\t", " \n "} {
			names := []string{"token", entry}
			_, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
				s.Logging = &synapsev1alpha1.LoggingSpec{RedactQueryParams: &names}
			})})
			if !errorAt(errs, field.ErrorTypeInvalid, "spec.logging.redactQueryParams[1]") || len(errs) != 1 {
				t.Errorf("%q: got %v, want one Invalid error at spec.logging.redactQueryParams[1]", entry, errs)
			}
		}
	})

	t.Run("accessLog sampleRate is rendered as a number", func(t *testing.T) {
		for rate, want := range map[string]float64{"0": 0, "0.0": 0, "1": 1, "1.0": 1, "0.5": 0.5, "0.25": 0.25, ".5": 0.5, "0.000001": 0.000001, "1.000": 1} {
			tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
				s.Logging = &synapsev1alpha1.LoggingSpec{AccessLog: &synapsev1alpha1.AccessLogSpec{SampleRate: rate}}
			})})
			wantAt(t, tree, "logging.access_log.sample_rate", want)
			wantAbsent(t, tree, "logging.access_log.always_keep_errors")
		}
	})

	t.Run("a bad accessLog sampleRate is refused", func(t *testing.T) {
		for _, rate := range []string{"-0.1", "-0", "1.1", "2", "abc", "NaN", "nan", "Inf", "+Inf", "-Inf", "inf", "1e-1", "0x1p-2", "1_0", "+0.5", "0.5 ", " 0.5", "0,5", "1.", ".", "99999999999999999999"} {
			_, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
				s.Logging = &synapsev1alpha1.LoggingSpec{AccessLog: &synapsev1alpha1.AccessLogSpec{SampleRate: rate}}
			})})
			if !errorAt(errs, field.ErrorTypeInvalid, "spec.logging.accessLog.sampleRate") || len(errs) != 1 {
				t.Errorf("%q: got %v, want one Invalid error at spec.logging.accessLog.sampleRate", rate, errs)
			}
		}
	})

	t.Run("accessLog alwaysKeepErrors renders true and false", func(t *testing.T) {
		for _, v := range []bool{true, false} {
			tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
				s.Logging = &synapsev1alpha1.LoggingSpec{AccessLog: &synapsev1alpha1.AccessLogSpec{AlwaysKeepErrors: &v}}
			})})
			wantAt(t, tree, "logging.access_log.always_keep_errors", v)
			wantAbsent(t, tree, "logging.access_log.sample_rate")
		}
	})

	t.Run("an empty accessLog renders nothing", func(t *testing.T) {
		tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
			s.Logging = &synapsev1alpha1.LoggingSpec{AccessLog: &synapsev1alpha1.AccessLogSpec{}}
		})})
		wantAbsent(t, tree, "logging.access_log")
	})

	t.Run("raw access_log keys the operator does not own are kept", func(t *testing.T) {
		tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(rawConfig(`{"logging":{"access_log":{"future_key":7}}}`))})
		wantAt(t, tree, "logging.access_log.future_key", float64(7))
	})

	t.Run("the raw keys of the new fields are refused", func(t *testing.T) {
		for path, doc := range map[string]string{
			"proxy.tls_handshake_timeout_ms":        `{"proxy":{"tls_handshake_timeout_ms":500}}`,
			"logging.redact_query_params":           `{"logging":{"redact_query_params":[]}}`,
			"logging.access_log.sample_rate":        `{"logging":{"access_log":{"sample_rate":0.5}}}`,
			"logging.access_log.always_keep_errors": `{"logging":{"access_log":{"always_keep_errors":false}}}`,
		} {
			_, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(rawConfig(doc))})
			if !errorAt(errs, field.ErrorTypeForbidden, "spec.config."+path) {
				t.Errorf("%s: got %v, want a Forbidden error", path, errs)
			}
		}
	})

	t.Run("no proxyProtocol renders no proxy.protocol", func(t *testing.T) {
		tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig()})
		wantAbsent(t, tree, "proxy.protocol")
	})

	// The key is only ever taken from the referenced Secret.
	t.Run("no API key without a reference", func(t *testing.T) {
		tree := renderedTree(t, ProxyConfigInput{APIKey: "stray", Proxy: proxyForConfig()})
		wantAbsent(t, tree, "platform.api_key")
	})
}

// A SynapseProxy with nothing but listeners has to behave like a default
// install of the chart did. These are the chart settings that differ from
// Synapse's built-in defaults; the list is literal on purpose.
func TestRenderProxyConfig_Defaults(t *testing.T) {
	tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig()})

	wantAt(t, tree, "daemon.working_directory", "/var/lib/synapse")
	wantAt(t, tree, "ids.enabled", true)
	wantAt(t, tree, "ids.enforce_block", true)
	wantAt(t, tree, "logging.file_logging_enabled", false)
	wantAt(t, tree, "platform.threat.url", "https://download.gen0sec.com/v1")
	wantAt(t, tree, "platform.threat.path", "/var/lib/synapse")
	wantAt(t, tree, "platform.geoip.country.url", "https://github.com/gen0sec/geoip-databases/raw/download/ipinfo_lite.mmdb")
	wantAt(t, tree, "platform.geoip.country.path", "/var/lib/synapse/ipinfo_lite.mmdb")
	wantAt(t, tree, "proxy.default_certificate", "_default")
	wantAt(t, tree, "proxy.h2c", true)
	wantAt(t, tree, "proxy.captcha.token_ttl", float64(7200))
	wantAt(t, tree, "proxy.captcha.cache_ttl", float64(300))
	if got, _ := at(tree, "ids.rule_paths"); !slices.Equal(stringsOf(got), []string{"/etc/synapse/rules/*.rules"}) {
		t.Errorf("ids.rule_paths = %v", got)
	}

	// Synapse does not apply its per-key defaults to a section that is
	// missing altogether, so these two must be rendered whatever they hold.
	for _, section := range []string{"platform", "logging"} {
		if _, ok := at(tree, section); !ok {
			t.Errorf("no %s section", section)
		}
	}

	// Chart settings deliberately not carried over: a section only some
	// builds of Synapse know, a flag Synapse overwrites at start, and a
	// placeholder address for a Redis that is not there.
	wantAbsent(t, tree, "classifier")
	wantAbsent(t, tree, "platform.include_response_body")
	wantAbsent(t, tree, "proxy.redis")
}

func stringsOf(v any) []string {
	list, _ := v.([]any)
	out := make([]string, 0, len(list))
	for _, item := range list {
		s, _ := item.(string)
		out = append(out, s)
	}
	return out
}

func TestRenderProxyConfig_RawConfigMergesOverDefaults(t *testing.T) {
	tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(rawConfig(`{
		"ids": {"enforce_block": false, "rule_paths": ["/custom/*.rules"]},
		"proxy": {"redis": {"url": "redis://cache:6379/0"}},
		"daemon": {"working_directory": null},
		"telemetry": {"enabled": true, "tracing": null}
	}`))})

	wantAt(t, tree, "ids.enforce_block", false)                // a default, overridden
	wantAt(t, tree, "ids.enabled", true)                       // its sibling default survives
	wantAt(t, tree, "proxy.redis.url", "redis://cache:6379/0") // a key the operator has no default for
	wantAt(t, tree, "proxy.h2c", true)                         // and the defaults beside it survive
	wantAbsent(t, tree, "daemon.working_directory")            // null removes a default
	wantAt(t, tree, "telemetry.enabled", true)                 // a section the operator knows nothing about
	wantAbsent(t, tree, "telemetry.tracing")                   // null is never passed on to Synapse
	wantAt(t, tree, "mode", "proxy")
	// A list replaces the default list; the two are not concatenated.
	if got, _ := at(tree, "ids.rule_paths"); !slices.Equal(stringsOf(got), []string{"/custom/*.rules"}) {
		t.Errorf("ids.rule_paths = %v", got)
	}
}

// With post-TLS inspection offloaded to the node's agent, the defaults do not
// start an IDS in the proxy too. Every other mode keeps it, and so does a
// spec.config that asks for it.
func TestRenderProxyConfig_OffloadStartsNoIDSInTheProxy(t *testing.T) {
	defaultPaths := []string{"/etc/synapse/rules/*.rules"}
	custom := []string{"/custom/*.rules"}
	for name, c := range map[string]struct {
		config  string
		enabled any // nil: the key is absent
		paths   []string
	}{
		"offload":                    {`{"ids": {"post_tls": {"mode": "offload", "socket": "/run/synapse/ids-l7.sock"}}}`, false, nil},
		"offload, own rule paths":    {`{"ids": {"rule_paths": ["/custom/*.rules"], "post_tls": {"mode": "offload"}}}`, false, custom},
		"offload, no interface ids":  {`{"network": {"interfaces": {"wan": {"match": {"name": "eth0"}, "features": ["firewall"]}}}, "ids": {"post_tls": {"mode": "offload"}}}`, false, nil},
		"offload, enabled":           {`{"ids": {"enabled": true, "post_tls": {"mode": "offload"}}}`, true, defaultPaths},
		"offload, enabled and paths": {`{"ids": {"enabled": true, "rule_paths": ["/custom/*.rules"], "post_tls": {"mode": "offload"}}}`, true, custom},
		"offload, enabled removed":   {`{"ids": {"enabled": null, "post_tls": {"mode": "offload"}}}`, nil, defaultPaths},
		// Synapse refuses an interface with either feature and no IDS.
		"offload, interface ids":        {`{"network": {"interfaces": {"lan": {"match": {"name": "eth1"}}, "wan": {"match": {"name": "eth0"}, "features": ["firewall", "ids"]}}}, "ids": {"post_tls": {"mode": "offload"}}}`, true, defaultPaths},
		"offload, interface ids_egress": {`{"network": {"interfaces": {"wan": {"match": {"name": "eth0"}, "features": ["ids_egress"]}}}, "ids": {"post_tls": {"mode": "offload"}}}`, true, defaultPaths},
		// Nothing else inspects the traffic of these.
		"off":    {`{"ids": {"post_tls": {"mode": "off"}}}`, true, defaultPaths},
		"inline": {`{"ids": {"post_tls": {"mode": "inline"}}}`, true, defaultPaths},
		"unset":  {`{}`, true, defaultPaths},
	} {
		t.Run(name, func(t *testing.T) {
			tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(rawConfig(c.config))})
			if c.enabled == nil {
				wantAbsent(t, tree, "ids.enabled")
			} else {
				wantAt(t, tree, "ids.enabled", c.enabled)
			}
			if c.paths == nil {
				wantAbsent(t, tree, "ids.rule_paths")
			} else if got, _ := at(tree, "ids.rule_paths"); !slices.Equal(stringsOf(got), c.paths) {
				t.Errorf("ids.rule_paths = %v, want %v", got, c.paths)
			}
			wantAt(t, tree, "ids.enforce_block", true)
		})
	}
}

// The literal list is the contract. A key added to or dropped from the
// renderer's own table without a matching change here fails the test.
func TestRenderProxyConfig_RefusesKeysItOwns(t *testing.T) {
	owned := map[string]string{
		"mode":                                      `"proxy"`,
		"daemon.enabled":                            `false`,
		"proxy.listeners":                           `[]`,
		"proxy.address_http":                        `"0.0.0.0:80"`,
		"proxy.address_tls":                         `"0.0.0.0:443"`,
		"proxy.certificates":                        `"/certs"`,
		"proxy.upstream.conf":                       `"/x/upstreams.yaml"`,
		"proxy.enabled":                             `false`,
		"proxy.acme":                                `{"enabled": true}`,
		"firewall.ids":                              `{"enforce_block": false}`,
		"proxy.internal_services.enabled":           `false`,
		"proxy.tls_grade":                           `"unsafe"`,
		"proxy.trusted_proxies":                     `["0.0.0.0/0"]`,
		"proxy.protocol":                            `{"enabled": true}`,
		"proxy.client_ip_header":                    `"X-Real-IP"`,
		"proxy.tls_handshake_timeout_ms":            `500`,
		"proxy.server.threads":                      `4`,
		"proxy.server.work_stealing":                `false`,
		"proxy.server.upstream_keepalive_pool_size": `10`,
		"proxy.server.listener_tasks_per_fd":        `2`,
		"tags":                                      `["a"]`,
		"exclude_tags":                              `["a"]`,
		"logging.level":                             `"trace"`,
		"logging.redact_query_params":               `[]`,
		"logging.access_log.sample_rate":            `0.5`,
		"logging.access_log.always_keep_errors":     `false`,
		"platform.api_key":                          `"plaintext"`,
		"pingora":                                   `{}`,
		"arxignis":                                  `{}`,
	}

	var tablePaths []string
	for _, k := range ownedConfigKeys {
		tablePaths = append(tablePaths, k.path)
	}
	slices.Sort(tablePaths)
	var listed []string
	for path := range owned {
		listed = append(listed, path)
	}
	slices.Sort(listed)
	if !slices.Equal(tablePaths, listed) {
		t.Fatalf("renderer owns %v\nthis test covers %v", tablePaths, listed)
	}

	nested := func(path, value string) string {
		parts := strings.Split(path, ".")
		doc := value
		for i := len(parts) - 1; i >= 0; i-- {
			doc = `{"` + parts[i] + `": ` + doc + `}`
		}
		return doc
	}

	for path, value := range owned {
		t.Run(path, func(t *testing.T) {
			out, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(rawConfig(nested(path, value)))})
			if !errorAt(errs, field.ErrorTypeForbidden, "spec.config."+path) {
				t.Errorf("no Forbidden error at spec.config.%s; got %v", path, errs)
			}
			if len(out.YAML) != 0 || out.Hash != "" {
				t.Error("a config was rendered despite the error")
			}
		})
	}

	// Setting the very value the operator would set is refused all the same:
	// the key has one owner, whatever the value.
	t.Run("even with the operator's own value", func(t *testing.T) {
		_, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(rawConfig(`{"mode": "proxy"}`))})
		if !errorAt(errs, field.ErrorTypeForbidden, "spec.config.mode") {
			t.Errorf("got %v", errs)
		}
	})

	// One pass reports every offending key, not just the first.
	t.Run("all at once", func(t *testing.T) {
		_, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(rawConfig(`{
			"mode": "agent",
			"proxy": {"certificates": "/certs", "tls_grade": "unsafe", "h2c": true},
			"pingora": {}
		}`))})
		for _, path := range []string{"mode", "proxy.certificates", "proxy.tls_grade", "pingora"} {
			if !errorAt(errs, field.ErrorTypeForbidden, "spec.config."+path) {
				t.Errorf("no error for %s", path)
			}
		}
		if len(errs) != 4 {
			t.Errorf("%d errors, want 4: %v", len(errs), errs)
		}
	})
}

func TestRenderProxyConfig_RefusesAScalarWhereItNeedsAnObject(t *testing.T) {
	for _, doc := range []string{`{"proxy": "x"}`, `{"proxy": {"upstream": 5}}`, `{"daemon": []}`} {
		t.Run(doc, func(t *testing.T) {
			out, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(rawConfig(doc))})
			if len(errs) != 1 || errs[0].Type != field.ErrorTypeInvalid || !strings.HasPrefix(errs[0].Field, "spec.config.") {
				t.Errorf("got %v, want one Invalid error under spec.config", errs)
			}
			if len(out.YAML) != 0 {
				t.Error("a config was rendered despite the error")
			}
		})
	}
}

func TestRenderProxyConfig_RefusesConfigThatIsNotAnObject(t *testing.T) {
	for _, doc := range []string{`"mode: proxy"`, `[1]`, `{`} {
		t.Run(doc, func(t *testing.T) {
			_, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(rawConfig(doc))})
			if !errorAt(errs, field.ErrorTypeInvalid, "spec.config") {
				t.Errorf("got %v, want an Invalid error at spec.config", errs)
			}
		})
	}
}

func TestRenderProxyConfig_TrustedProxies(t *testing.T) {
	t.Run("addresses and prefixes of both families", func(t *testing.T) {
		renderOK(t, ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
			s.TrustedProxies = []string{"10.0.0.0/8", "192.0.2.7", "fd00::/8", "2001:db8::1"}
		})})
	})

	// Synapse skips an entry it cannot parse and only logs it, which turns a
	// typo into a proxy that silently trusts nobody.
	t.Run("anything else is refused", func(t *testing.T) {
		_, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) {
			// The last is a real address, with a zone Synapse cannot parse.
			s.TrustedProxies = []string{"10.0.0.0/8", "10.0.0.0/33", "lb.example.test", "10.0.0.0/8 ", "fe80::1%eth0"}
		})})
		for _, path := range []string{"spec.trustedProxies[1]", "spec.trustedProxies[2]", "spec.trustedProxies[3]", "spec.trustedProxies[4]"} {
			if !errorAt(errs, field.ErrorTypeInvalid, path) {
				t.Errorf("no Invalid error at %s; got %v", path, errs)
			}
		}
		if len(errs) != 4 {
			t.Errorf("%d errors, want 4: %v", len(errs), errs)
		}
	})
}

// The internal services listen on loopback inside the same pod, so a public
// listener on that port cannot bind.
func TestRenderProxyConfig_ListenerMayNotTakeTheInternalServicesPort(t *testing.T) {
	listener := func(port int32) func(*synapsev1alpha1.SynapseProxySpec) {
		return func(s *synapsev1alpha1.SynapseProxySpec) { s.Listeners[0].Port = port }
	}

	_, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(listener(9180))})
	if !errorAt(errs, field.ErrorTypeInvalid, "spec.listeners[0].port") {
		t.Errorf("default internal port: got %v", errs)
	}

	moved := rawConfig(`{"proxy": {"internal_services": {"port": 9999}}}`)
	renderOK(t, ProxyConfigInput{Proxy: proxyForConfig(listener(9180), moved)})

	_, errs = RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(listener(9999), moved)})
	if !errorAt(errs, field.ErrorTypeInvalid, "spec.listeners[0].port") {
		t.Errorf("moved internal port: got %v", errs)
	}
}

func TestRenderProxyConfig_IsDeterministic(t *testing.T) {
	// The same document with its keys in two different orders.
	a := `{"telemetry": {"enabled": true, "otlp": {"endpoint": "e", "headers": {"x": "1", "y": "2"}}}, "proxy": {"h2c": false, "redis": {"prefix": "p"}}}`
	b := `{"proxy": {"redis": {"prefix": "p"}, "h2c": false}, "telemetry": {"otlp": {"headers": {"y": "2", "x": "1"}, "endpoint": "e"}, "enabled": true}}`

	first := renderOK(t, ProxyConfigInput{Proxy: proxyForConfig(rawConfig(a))})
	for range 20 {
		for _, doc := range []string{a, b} {
			out := renderOK(t, ProxyConfigInput{Proxy: proxyForConfig(rawConfig(doc))})
			if string(out.YAML) != string(first.YAML) || out.Hash != first.Hash {
				t.Fatalf("output changed between renders of the same config:\n%s\nvs\n%s", first.YAML, out.YAML)
			}
		}
	}
}

// The hash names the Secret the pods mount, so it decides when they roll.
func TestRenderProxyConfig_HashTracksTheRenderedConfigOnly(t *testing.T) {
	withKey := func(s *synapsev1alpha1.SynapseProxySpec) {
		s.Platform = &synapsev1alpha1.PlatformSpec{
			APIKeySecretRef: &synapsev1alpha1.SecretKeyReference{Name: "creds", Key: "API_KEY"},
		}
	}
	base := renderOK(t, ProxyConfigInput{APIKey: "k-1", Proxy: proxyForConfig(withKey)}).Hash

	moves := map[string]ProxyConfigInput{
		"a listener port": {APIKey: "k-1", Proxy: proxyForConfig(withKey, func(s *synapsev1alpha1.SynapseProxySpec) { s.Listeners[0].Port = 8080 })},
		"a typed field":   {APIKey: "k-1", Proxy: proxyForConfig(withKey, func(s *synapsev1alpha1.SynapseProxySpec) { s.Logging = &synapsev1alpha1.LoggingSpec{Level: "debug"} })},
		"raw config":      {APIKey: "k-1", Proxy: proxyForConfig(withKey, rawConfig(`{"proxy": {"h2c": false}}`))},
		"the API key":     {APIKey: "k-2", Proxy: proxyForConfig(withKey)},
		"tags":            {APIKey: "k-1", Proxy: proxyForConfig(withKey, proxyWithTags([]string{"web"}, nil))},
		"exclude tags":    {APIKey: "k-1", Proxy: proxyForConfig(withKey, proxyWithTags(nil, []string{"web"}))},
		"a CPU request without a limit": {APIKey: "k-1", Proxy: proxyForConfig(withKey, func(s *synapsev1alpha1.SynapseProxySpec) {
			s.Resources.Requests = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}
		})},
	}
	for name, in := range moves {
		if got := renderOK(t, in).Hash; got == base {
			t.Errorf("changing %s left the hash at %s", name, got)
		}
	}

	replicas := int32(5)
	stays := map[string]func(*synapsev1alpha1.SynapseProxySpec){
		"replicas":  func(s *synapsev1alpha1.SynapseProxySpec) { s.Replicas = &replicas },
		"the image": func(s *synapsev1alpha1.SynapseProxySpec) { s.Image = "example.test/synapse:2.0.0" },
		"the Service": func(s *synapsev1alpha1.SynapseProxySpec) {
			s.Service = &synapsev1alpha1.ProxyServiceSpec{Type: corev1.ServiceTypeLoadBalancer}
		},
		"scheduling": func(s *synapsev1alpha1.SynapseProxySpec) {
			s.NodeSelector = map[string]string{"edge": "true"}
			// With a CPU limit, the request does not set proxy.server.threads.
			s.Resources.Requests = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}
			s.Resources.Limits = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}
		},
	}
	for name, mutate := range stays {
		if got := renderOK(t, ProxyConfigInput{APIKey: "k-1", Proxy: proxyForConfig(withKey, mutate)}).Hash; got != base {
			t.Errorf("changing %s moved the hash; pods would roll for nothing", name)
		}
	}

	other := proxyForConfig(withKey)
	other.Name, other.Namespace = "other", "elsewhere"
	if got := renderOK(t, ProxyConfigInput{APIKey: "k-1", Proxy: other}).Hash; got != base {
		t.Error("the hash depends on the object's name")
	}
}

// A null removes one default. On a whole section it would remove every
// default under it, and that is how a section whose keys are all commented
// out reads: `platform:` with nothing beneath it. Synapse would then come up
// with telemetry, the threat feed and GeoIP off, or with the IDS off, and
// nothing would say so.
func TestRenderProxyConfig_RefusesANullOnASectionOfDefaults(t *testing.T) {
	for _, doc := range []string{
		`{"platform": null}`, `{"logging": null}`, `{"ids": null}`, `{"proxy": null}`, `{"daemon": null}`,
		`{"platform": {"threat": null}}`, `{"proxy": {"captcha": null}}`,
	} {
		t.Run(doc, func(t *testing.T) {
			out, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(rawConfig(doc))})
			if len(errs) != 1 || errs[0].Type != field.ErrorTypeInvalid || !strings.HasPrefix(errs[0].Field, "spec.config.") {
				t.Errorf("got %v, want one Invalid error under spec.config", errs)
			}
			if len(out.YAML) != 0 {
				t.Error("a config was rendered despite the error")
			}
		})
	}

	// Controls: a null still removes a single default, and is harmless on a
	// section the operator has no defaults in.
	tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(rawConfig(`{"proxy": {"h2c": null}, "telemetry": null}`))})
	wantAbsent(t, tree, "proxy.h2c")
	wantAbsent(t, tree, "telemetry")
	wantAt(t, tree, "proxy.default_certificate", "_default")
}

func TestRenderProxyConfig_NullsInsideLists(t *testing.T) {
	// A list element cannot be "removed"; a null there is a mistake.
	_, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(rawConfig(`{"ids": {"rule_paths": ["/a", null]}}`))})
	if !errorAt(errs, field.ErrorTypeInvalid, "spec.config.ids.rule_paths[1]") || len(errs) != 1 {
		t.Errorf("got %v, want one Invalid error at the null element", errs)
	}

	// Inside an object that is itself in a list, a null is dropped like any
	// other: it never reaches Synapse.
	tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(rawConfig(`{"x": [{"a": null, "b": 1, "c": [{"d": null, "e": true}]}]}`))})
	x, _ := at(tree, "x")
	got, _ := yaml.Marshal(x)
	if want := "- b: 1\n  c:\n  - e: true\n"; string(got) != want {
		t.Errorf("x renders as\n%swant\n%s", got, want)
	}
}

// YAML cannot carry these, and nothing in a Synapse config has a use for them.
func TestRenderProxyConfig_RefusesControlCharacters(t *testing.T) {
	cases := map[string]string{
		`{"telemetry": {"resource": {"attributes": {"a": "x\u007fy"}}}}`: "spec.config.telemetry.resource.attributes.a",
		`{"telemetry": {"otlp": {"endpoint": "http://c\u0085"}}}`:        "spec.config.telemetry.otlp.endpoint",
		`{"ids": {"rule_paths": ["/a", "/b\u0001"]}}`:                    "spec.config.ids.rule_paths[1]",
		`{"x": [{"a": "y\u007f"}]}`:                                      "spec.config.x[0].a",
	}
	for doc, path := range cases {
		t.Run(path, func(t *testing.T) {
			out, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(rawConfig(doc))})
			if !errorAt(errs, field.ErrorTypeInvalid, path) || len(errs) != 1 {
				t.Errorf("got %v, want one Invalid error at %s", errs, path)
			}
			if len(out.YAML) != 0 {
				t.Error("a config was rendered despite the error")
			}
		})
	}

	// A key is text too.
	if _, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(rawConfig(`{"telemetry": {"a\u007fb": 1}}`))}); !errorAt(errs, field.ErrorTypeInvalid, "spec.config.telemetry") || len(errs) != 1 {
		t.Errorf("a key with a control character: got %v", errs)
	}

	// Tabs and line breaks are ordinary text.
	renderOK(t, ProxyConfigInput{Proxy: proxyForConfig(rawConfig(`{"telemetry": {"resource": {"attributes": {"a": "one\ttwo\nthree"}}}}`))})
}

func TestRenderProxyConfig_APIKeyValue(t *testing.T) {
	withKey := func(s *synapsev1alpha1.SynapseProxySpec) {
		s.Platform = &synapsev1alpha1.PlatformSpec{
			APIKeySecretRef: &synapsev1alpha1.SecretKeyReference{Name: "creds", Key: "API_KEY"},
		}
	}

	// A Secret made from a file or with `echo` ends in a newline. Synapse
	// would send it along, and every call to the platform would fail quietly.
	t.Run("surrounding whitespace is not part of the key", func(t *testing.T) {
		plain := renderOK(t, ProxyConfigInput{APIKey: "k-123", Proxy: proxyForConfig(withKey)})
		for _, padded := range []string{"k-123\n", "k-123\r\n", "  k-123\t\n"} {
			in := ProxyConfigInput{APIKey: padded, Proxy: proxyForConfig(withKey)}
			wantAt(t, renderedTree(t, in), "platform.api_key", "k-123")
			if got := renderOK(t, in).Hash; got != plain.Hash {
				t.Errorf("key %q changes the hash; the same key would roll the pods", padded)
			}
		}
	})

	t.Run("what cannot be a key is refused", func(t *testing.T) {
		for name, key := range map[string]string{
			"empty": "", "only whitespace": " \n", "a space inside": "k 123", "a line break inside": "k-1\nk-2",
			"a control character": "k-1\x7f23", "bytes that are not text": "k-\xff\xfe",
		} {
			out, errs := RenderProxyConfig(ProxyConfigInput{APIKey: key, Proxy: proxyForConfig(withKey)})
			if !errorAt(errs, field.ErrorTypeInvalid, "spec.platform.apiKeySecretRef") || len(errs) != 1 {
				t.Errorf("%s: got %v, want one Invalid error at spec.platform.apiKeySecretRef", name, errs)
			}
			if len(out.YAML) != 0 {
				t.Errorf("%s: a config was rendered despite the error", name)
			}
			// The message must not repeat what was in the Secret.
			if len(errs) > 0 && strings.TrimSpace(key) != "" && strings.Contains(errs.ToAggregate().Error(), strings.TrimSpace(key)) {
				t.Errorf("%s: the error quotes the key: %v", name, errs)
			}
		}
	})
}

// Read permissively, a port that is not a plain number would be taken for
// Synapse's default, and the check against the listeners would be made
// against the wrong port.
func TestRenderProxyConfig_InternalServicesPortMustBeAPort(t *testing.T) {
	for _, port := range []string{`9999.0`, `1e4`, `"9999"`, `0`, `-1`, `65536`, `true`, `[9999]`} {
		t.Run(port, func(t *testing.T) {
			doc := `{"proxy": {"internal_services": {"port": ` + port + `}}}`
			out, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(rawConfig(doc))})
			if !errorAt(errs, field.ErrorTypeInvalid, "spec.config.proxy.internal_services.port") || len(errs) != 1 {
				t.Errorf("got %v, want one Invalid error at the port", errs)
			}
			if len(out.YAML) != 0 {
				t.Error("a config was rendered despite the error")
			}
		})
	}
}

// The API server enforces both through the CRD. A CRD older than the
// operator would not, and either mistake starts a proxy that listens on
// nothing without saying so.
func TestRenderProxyConfig_Listeners(t *testing.T) {
	_, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) { s.Listeners = nil })})
	if !errorAt(errs, field.ErrorTypeRequired, "spec.listeners") {
		t.Errorf("no listeners: got %v", errs)
	}

	_, errs = RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(func(s *synapsev1alpha1.SynapseProxySpec) { s.Listeners[0].Protocol = "UDP" })})
	if !errorAt(errs, field.ErrorTypeNotSupported, "spec.listeners[0].protocol") {
		t.Errorf("unknown protocol: got %v", errs)
	}
}

// The errors end up in the resource's status. If their order moved from one
// render to the next, so would the status, for as long as the spec is wrong.
func TestRenderProxyConfig_ErrorsComeInAStableOrder(t *testing.T) {
	in := ProxyConfigInput{Proxy: proxyForConfig(rawConfig(`{
		"platform": null, "logging": null, "ids": null, "daemon": null, "mode": "agent",
		"a": ["x\u007f"], "b": ["y\u007f"], "c": [null], "d": [null]
	}`), func(s *synapsev1alpha1.SynapseProxySpec) { s.TrustedProxies = []string{"nope", "neither"} })}

	_, first := RenderProxyConfig(in)
	if len(first) < 10 {
		t.Fatalf("%d errors, want the whole set: %v", len(first), first)
	}
	for range 30 {
		_, again := RenderProxyConfig(in)
		if again.ToAggregate().Error() != first.ToAggregate().Error() {
			t.Fatalf("the same spec reported its errors in a different order:\n%v\nvs\n%v", first, again)
		}
	}
}

func proxyWithTags(tags, exclude []string) func(*synapsev1alpha1.SynapseProxySpec) {
	return func(s *synapsev1alpha1.SynapseProxySpec) {
		s.Tags = tags
		s.ExcludeTags = exclude
	}
}

func TestRenderProxyConfig_Tags(t *testing.T) {
	tree := func(mutate ...func(*synapsev1alpha1.SynapseProxySpec)) map[string]any {
		var tr map[string]any
		if err := yaml.Unmarshal(renderOK(t, ProxyConfigInput{Proxy: proxyForConfig(mutate...)}).YAML, &tr); err != nil {
			t.Fatal(err)
		}
		return tr
	}

	t.Run("unset renders neither key", func(t *testing.T) {
		tr := tree()
		wantAbsent(t, tr, "tags")
		wantAbsent(t, tr, "exclude_tags")
	})
	t.Run("empty lists render neither key", func(t *testing.T) {
		tr := tree(proxyWithTags([]string{}, []string{}))
		wantAbsent(t, tr, "tags")
		wantAbsent(t, tr, "exclude_tags")
	})
	t.Run("tags alone", func(t *testing.T) {
		tr := tree(proxyWithTags([]string{"web-*", "db"}, nil))
		wantList(t, tr, "tags", []any{"web-*", "db"})
		wantAbsent(t, tr, "exclude_tags")
	})
	t.Run("exclude tags alone", func(t *testing.T) {
		tr := tree(proxyWithTags(nil, []string{"canary"}))
		wantAbsent(t, tr, "tags")
		wantList(t, tr, "exclude_tags", []any{"canary"})
	})
}

func TestRenderProxyConfig_Server(t *testing.T) {
	cpu := func(requests, limits string) func(*synapsev1alpha1.SynapseProxySpec) {
		return func(s *synapsev1alpha1.SynapseProxySpec) {
			if requests != "" {
				s.Resources.Requests = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(requests)}
			}
			if limits != "" {
				s.Resources.Limits = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(limits)}
			}
		}
	}
	server := func(f func(*synapsev1alpha1.ProxyServerSpec)) func(*synapsev1alpha1.SynapseProxySpec) {
		return func(s *synapsev1alpha1.SynapseProxySpec) {
			s.Server = &synapsev1alpha1.ProxyServerSpec{}
			f(s.Server)
		}
	}
	i32 := func(n int32) *int32 { return &n }
	thr := func(v intstr.IntOrString) *intstr.IntOrString { return &v }
	bl := func(b bool) *bool { return &b }

	keys := []string{"threads", "work_stealing", "upstream_keepalive_pool_size", "listener_tasks_per_fd"}
	cases := []struct {
		name  string
		muts  []func(*synapsev1alpha1.SynapseProxySpec)
		want  map[string]string // leaf key to fmt.Sprint of the value; others absent
		isInt string            // leaf key that MUST be an int64
	}{
		{name: "unset renders nothing", want: map[string]string{}},
		{name: "an empty server renders nothing", muts: []func(*synapsev1alpha1.SynapseProxySpec){server(func(*synapsev1alpha1.ProxyServerSpec) {})}, want: map[string]string{}},
		{name: "threads alone", muts: []func(*synapsev1alpha1.SynapseProxySpec){server(func(s *synapsev1alpha1.ProxyServerSpec) { s.Threads = thr(intstr.FromInt32(6)) })},
			want: map[string]string{"threads": "6"}, isInt: "threads"},
		{name: "threads auto", muts: []func(*synapsev1alpha1.SynapseProxySpec){server(func(s *synapsev1alpha1.ProxyServerSpec) { s.Threads = thr(intstr.FromString("auto")) })},
			want: map[string]string{"threads": "auto"}},
		{name: "workStealing false alone", muts: []func(*synapsev1alpha1.SynapseProxySpec){server(func(s *synapsev1alpha1.ProxyServerSpec) { s.WorkStealing = bl(false) })},
			want: map[string]string{"work_stealing": "false"}},
		{name: "pool alone", muts: []func(*synapsev1alpha1.SynapseProxySpec){server(func(s *synapsev1alpha1.ProxyServerSpec) { s.UpstreamKeepalivePoolSize = i32(300) })},
			want: map[string]string{"upstream_keepalive_pool_size": "300"}, isInt: "upstream_keepalive_pool_size"},
		{name: "tasks alone", muts: []func(*synapsev1alpha1.SynapseProxySpec){server(func(s *synapsev1alpha1.ProxyServerSpec) { s.ListenerTasksPerFD = i32(3) })},
			want: map[string]string{"listener_tasks_per_fd": "3"}, isInt: "listener_tasks_per_fd"},
		{name: "all four", muts: []func(*synapsev1alpha1.SynapseProxySpec){server(func(s *synapsev1alpha1.ProxyServerSpec) {
			s.Threads, s.WorkStealing, s.UpstreamKeepalivePoolSize, s.ListenerTasksPerFD = thr(intstr.FromInt32(2)), bl(true), i32(64), i32(8)
		})}, want: map[string]string{"threads": "2", "work_stealing": "true", "upstream_keepalive_pool_size": "64", "listener_tasks_per_fd": "8"}},
		{name: "a CPU request without a limit rounds up", muts: []func(*synapsev1alpha1.SynapseProxySpec){cpu("1500m", "")},
			want: map[string]string{"threads": "2"}, isInt: "threads"},
		{name: "a small request rounds up to 1", muts: []func(*synapsev1alpha1.SynapseProxySpec){cpu("500m", "")},
			want: map[string]string{"threads": "1"}},
		{name: "a whole request is kept", muts: []func(*synapsev1alpha1.SynapseProxySpec){cpu("4", "")},
			want: map[string]string{"threads": "4"}},
		{name: "a request above 1024 is capped", muts: []func(*synapsev1alpha1.SynapseProxySpec){cpu("2000", "")},
			want: map[string]string{"threads": "1024"}},
		{name: "a request whose milli value overflows is capped", muts: []func(*synapsev1alpha1.SynapseProxySpec){cpu("9223372036854775", "")},
			want: map[string]string{"threads": "1024"}},
		{name: "a request of the largest int64 is capped", muts: []func(*synapsev1alpha1.SynapseProxySpec){cpu("9223372036854775807", "")},
			want: map[string]string{"threads": "1024"}},
		{name: "a request of 1e19 is capped", muts: []func(*synapsev1alpha1.SynapseProxySpec){cpu("10000000000000000000", "")},
			want: map[string]string{"threads": "1024"}},
		{name: "a request with a limit renders nothing", muts: []func(*synapsev1alpha1.SynapseProxySpec){cpu("1500m", "2")}, want: map[string]string{}},
		{name: "a limit alone renders nothing", muts: []func(*synapsev1alpha1.SynapseProxySpec){cpu("", "2")}, want: map[string]string{}},
		{name: "a zero request renders nothing", muts: []func(*synapsev1alpha1.SynapseProxySpec){cpu("0", "")}, want: map[string]string{}},
		{name: "an explicit value beats the request", muts: []func(*synapsev1alpha1.SynapseProxySpec){cpu("4", ""),
			server(func(s *synapsev1alpha1.ProxyServerSpec) { s.Threads = thr(intstr.FromInt32(3)) })},
			want: map[string]string{"threads": "3"}},
		{name: "explicit auto beats the request", muts: []func(*synapsev1alpha1.SynapseProxySpec){cpu("4", ""),
			server(func(s *synapsev1alpha1.ProxyServerSpec) { s.Threads = thr(intstr.FromString("auto")) })},
			want: map[string]string{"threads": "auto"}},
		{name: "other fields do not stop the request default", muts: []func(*synapsev1alpha1.SynapseProxySpec){cpu("2", ""),
			server(func(s *synapsev1alpha1.ProxyServerSpec) { s.WorkStealing = bl(false) })},
			want: map[string]string{"threads": "2", "work_stealing": "false"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(tc.muts...)})
			for _, k := range keys {
				got, has := at(tree, "proxy.server."+k)
				want, wantHas := tc.want[k]
				if has != wantHas {
					t.Fatalf("proxy.server.%s present = %v (%v), want %v", k, has, got, wantHas)
				}
				if has && fmt.Sprint(got) != want {
					t.Errorf("proxy.server.%s = %v, want %s", k, got, want)
				}
			}
			if tc.isInt != "" {
				out := string(renderOK(t, ProxyConfigInput{Proxy: proxyForConfig(tc.muts...)}).YAML)
				if strings.Contains(out, tc.isInt+": \"") {
					t.Errorf("%s rendered as a string:\n%s", tc.isInt, out)
				}
			}
		})
	}

	t.Run("the pingora alias stays refused", func(t *testing.T) {
		_, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxyForConfig(rawConfig(`{"pingora": {"server": {"threads": 2}}}`))})
		if !errorAt(errs, field.ErrorTypeForbidden, "spec.config.pingora") {
			t.Errorf("got %v", errs)
		}
	})
	t.Run("a sibling key under proxy.server is still passed through", func(t *testing.T) {
		tree := renderedTree(t, ProxyConfigInput{Proxy: proxyForConfig(rawConfig(`{"proxy": {"server": {"other": 1}}}`))})
		if got, ok := at(tree, "proxy.server.other"); !ok || fmt.Sprint(got) != "1" {
			t.Errorf("proxy.server.other = %v, %v", got, ok)
		}
	})
}
