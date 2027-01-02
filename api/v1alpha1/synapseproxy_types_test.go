package v1alpha1_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	autoscalingv1 "k8s.io/api/autoscaling/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/discovery"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"synapse-operator/api/v1alpha1"
	"synapse-operator/internal/testenv"
)

var (
	restCfg *rest.Config
	k8s     client.Client
	nameSeq atomic.Int64
)

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	cfg, stop, err := testenv.Start()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = stop() }()

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	restCfg, k8s = cfg, c
	return m.Run()
}

// validProxy is the smallest SynapseProxy the API accepts. Every rejection
// case below starts from it and breaks exactly one thing.
func validProxy() *v1alpha1.SynapseProxy {
	return &v1alpha1.SynapseProxy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("proxy-%d", nameSeq.Add(1)),
			Namespace: "default",
		},
		Spec: v1alpha1.SynapseProxySpec{
			Image: "example.test/synapse:1.0.0",
			Listeners: []v1alpha1.Listener{
				{Name: "http", Port: 80, Protocol: "HTTP"},
			},
		},
	}
}

func pagesWith(block *v1alpha1.ResponsePage) *v1alpha1.ResponsePagesSpec {
	return &v1alpha1.ResponsePagesSpec{ConfigMapRef: v1alpha1.ObjectNameReference{Name: "pages"}, Block: block}
}

func setsWith(names ...string) *v1alpha1.ResponsePagesSpec {
	sp := &v1alpha1.ResponsePagesSpec{ConfigMapRef: v1alpha1.ObjectNameReference{Name: "pages"}}
	for _, n := range names {
		sp.Sets = append(sp.Sets, v1alpha1.ResponsePageSet{Name: n, Block: &v1alpha1.ResponsePage{HTML: "block.html"}})
	}
	return sp
}

func serverThreads(v intstr.IntOrString) *v1alpha1.ProxyServerSpec {
	return &v1alpha1.ProxyServerSpec{Threads: &v}
}

func mustCreate(t *testing.T, p *v1alpha1.SynapseProxy) {
	t.Helper()
	if err := k8s.Create(context.Background(), p); err != nil {
		t.Fatalf("create %s: %v", p.Name, err)
	}
	t.Cleanup(func() { _ = k8s.Delete(context.Background(), p) })
}

func TestSynapseProxy_MinimalIsAcceptedAndDefaulted(t *testing.T) {
	p := validProxy()
	mustCreate(t, p)

	if p.Spec.Replicas == nil || *p.Spec.Replicas != 1 {
		t.Errorf("replicas = %v, want it defaulted to 1", p.Spec.Replicas)
	}
	if p.Spec.HostOwnership != "Namespace" {
		t.Errorf("hostOwnership = %q, want it defaulted to Namespace", p.Spec.HostOwnership)
	}
}

func TestSynapseProxy_FullSpecIsAccepted(t *testing.T) {
	replicas := int32(3)
	p := validProxy()
	p.Name = strings.Repeat("a", 48) // the longest name allowed
	p.Spec.Replicas = &replicas
	p.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "registry"}}
	p.Spec.NodeSelector = map[string]string{"kubernetes.io/os": "linux"}
	p.Spec.Tolerations = []corev1.Toleration{{Key: "edge", Operator: corev1.TolerationOpExists}}
	p.Spec.Service = &v1alpha1.ProxyServiceSpec{
		Type:                  corev1.ServiceTypeLoadBalancer,
		Annotations:           map[string]string{"example.test/scheme": "internet-facing"},
		ExternalTrafficPolicy: corev1.ServiceExternalTrafficPolicyLocal,
	}
	p.Spec.Listeners = []v1alpha1.Listener{
		{Name: "http", Port: 80, Protocol: "HTTP"},
		{Name: "https", Port: 443, Protocol: "TLS"},
	}
	p.Spec.TLS = &v1alpha1.TLSSpec{Grade: "high"}
	p.Spec.TrustedProxies = []string{"10.0.0.0/8", "fd00::/8"}
	p.Spec.Logging = &v1alpha1.LoggingSpec{Level: "debug"}
	p.Spec.Tags = []string{"web-*"}
	p.Spec.ExcludeTags = []string{"canary"}
	threads, ws, pool, tasks := intstr.FromInt32(8), true, int32(256), int32(2)
	p.Spec.Server = &v1alpha1.ProxyServerSpec{
		Threads: &threads, WorkStealing: &ws, UpstreamKeepalivePoolSize: &pool, ListenerTasksPerFD: &tasks,
	}
	p.Spec.Platform = &v1alpha1.PlatformSpec{
		APIKeySecretRef: &v1alpha1.SecretKeyReference{Name: "synapse-credentials", Key: "API_KEY"},
	}
	mustCreate(t, p)
}

func TestSynapseProxy_HostOwnershipNoneIsAccepted(t *testing.T) {
	p := validProxy()
	p.Spec.HostOwnership = "None"
	mustCreate(t, p)
	if p.Spec.HostOwnership != "None" {
		t.Errorf("hostOwnership = %q, want None kept", p.Spec.HostOwnership)
	}
}

func TestSynapseProxy_ListenerTCPMSSBoundsAreAccepted(t *testing.T) {
	for _, mss := range []int32{88, 1360, 32767} {
		p := validProxy()
		p.Spec.Listeners[0].TCPMSS = &mss
		mustCreate(t, p)
		if p.Spec.Listeners[0].TCPMSS == nil || *p.Spec.Listeners[0].TCPMSS != mss {
			t.Errorf("tcpMSS = %v, want %d kept", p.Spec.Listeners[0].TCPMSS, mss)
		}
	}
}

func TestSynapseProxy_ServerBoundsAreAccepted(t *testing.T) {
	for _, threads := range []intstr.IntOrString{intstr.FromInt32(1), intstr.FromInt32(1024), intstr.FromString("auto")} {
		p := validProxy()
		pool, tasks := int32(65536), int32(64)
		p.Spec.Server = &v1alpha1.ProxyServerSpec{Threads: &threads, UpstreamKeepalivePoolSize: &pool, ListenerTasksPerFD: &tasks}
		mustCreate(t, p)
		if p.Spec.Server == nil {
			t.Fatal("spec.server was dropped")
		}
		if got := p.Spec.Server.Threads; got == nil || *got != threads {
			t.Errorf("threads = %v, want %v kept", got, threads)
		}
	}
	p := validProxy()
	pool, tasks := int32(1), int32(1)
	p.Spec.Server = &v1alpha1.ProxyServerSpec{UpstreamKeepalivePoolSize: &pool, ListenerTasksPerFD: &tasks}
	mustCreate(t, p)
}

func TestSynapseProxy_VolumesAreAccepted(t *testing.T) {
	p := validProxy()
	p.Spec.Volumes = []corev1.Volume{
		{Name: "host", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/run/synapse"}}},
		{Name: "rules", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: "my-rules"}}}},
	}
	p.Spec.VolumeMounts = []corev1.VolumeMount{
		{Name: "host", MountPath: "/run/synapse"},
		{Name: "rules", MountPath: "/etc/synapse/rules"},
		{Name: "rules", MountPath: "/etc/synapse/rules-again"},
	}
	mustCreate(t, p)
	if len(p.Spec.Volumes) != 2 || len(p.Spec.VolumeMounts) != 3 {
		t.Errorf("volumes = %d, mounts = %d, want 2 and 3 kept", len(p.Spec.Volumes), len(p.Spec.VolumeMounts))
	}
}

func emptyVolumes(n int) []corev1.Volume {
	volumes := make([]corev1.Volume, n)
	for i := range volumes {
		volumes[i] = corev1.Volume{Name: fmt.Sprintf("v%d", i),
			VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}
	}
	return volumes
}

func TestSynapseProxy_ResponsePageSetsAreAccepted(t *testing.T) {
	p := validProxy()
	p.Spec.ResponsePages = setsWith("strict", "a", strings.Repeat("b", 63))
	mustCreate(t, p)
	if got := len(p.Spec.ResponsePages.Sets); got != 3 {
		t.Errorf("sets = %d, want 3 kept", got)
	}

	only := validProxy()
	only.Spec.ResponsePages = setsWith("strict")
	mustCreate(t, only)

	var sixteen []string
	for i := range 16 {
		sixteen = append(sixteen, fmt.Sprintf("s%d", i))
	}
	many := validProxy()
	many.Spec.ResponsePages = setsWith(sixteen...)
	mustCreate(t, many)
}

func TestSynapseProxy_Rejects(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*v1alpha1.SynapseProxy)
		want   string // substring of the API server's message
	}{
		{"an empty image",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Image = "" },
			"spec.image"},
		{"an uppercase tag",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Tags = []string{"Web"} },
			"spec.tags"},
		{"a tag with a space",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Tags = []string{"a b"} },
			"spec.tags"},
		{"a bare star tag",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Tags = []string{"*"} },
			"spec.tags"},
		{"a double star tag",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Tags = []string{"web**"} },
			"spec.tags"},
		{"an empty response page",
			func(p *v1alpha1.SynapseProxy) { p.Spec.ResponsePages = pagesWith(&v1alpha1.ResponsePage{}) },
			"set at least one of html"},
		{"a response page set with no page",
			func(p *v1alpha1.SynapseProxy) {
				p.Spec.ResponsePages = &v1alpha1.ResponsePagesSpec{ConfigMapRef: v1alpha1.ObjectNameReference{Name: "pages"}}
			},
			"set at least one page"},
		{"two response page sets with one name",
			func(p *v1alpha1.SynapseProxy) { p.Spec.ResponsePages = setsWith("strict", "strict") },
			"Duplicate value"},
		{"a response page set name with an uppercase letter",
			func(p *v1alpha1.SynapseProxy) { p.Spec.ResponsePages = setsWith("Strict") },
			"spec.responsePages.sets[0].name"},
		{"a response page set name with an underscore",
			func(p *v1alpha1.SynapseProxy) { p.Spec.ResponsePages = setsWith("a_b") },
			"spec.responsePages.sets[0].name"},
		{"a 64-character response page set name",
			func(p *v1alpha1.SynapseProxy) { p.Spec.ResponsePages = setsWith(strings.Repeat("a", 64)) },
			"spec.responsePages.sets[0].name"},
		{"17 response page sets",
			func(p *v1alpha1.SynapseProxy) {
				var names []string
				for i := range 17 {
					names = append(names, fmt.Sprintf("s%d", i))
				}
				p.Spec.ResponsePages = setsWith(names...)
			},
			"must have at most 16 items"},
		{"a response page set with no page",
			func(p *v1alpha1.SynapseProxy) {
				p.Spec.ResponsePages = &v1alpha1.ResponsePagesSpec{
					ConfigMapRef: v1alpha1.ObjectNameReference{Name: "pages"},
					Sets:         []v1alpha1.ResponsePageSet{{Name: "strict"}},
				}
			},
			"set at least one page"},
		{"a response page set with an empty page",
			func(p *v1alpha1.SynapseProxy) {
				p.Spec.ResponsePages = &v1alpha1.ResponsePagesSpec{
					ConfigMapRef: v1alpha1.ObjectNameReference{Name: "pages"},
					Sets:         []v1alpha1.ResponsePageSet{{Name: "strict", Block: &v1alpha1.ResponsePage{}}},
				}
			},
			"set at least one of html"},
		{"a csp with a newline",
			func(p *v1alpha1.SynapseProxy) {
				p.Spec.ResponsePages = pagesWith(&v1alpha1.ResponsePage{CSP: "default-src 'none'\r\nSet-Cookie: a=b"})
			},
			"spec.responsePages.block.csp"},
		{"a csp of 4097 bytes",
			func(p *v1alpha1.SynapseProxy) {
				p.Spec.ResponsePages = pagesWith(&v1alpha1.ResponsePage{CSP: strings.Repeat("a", 4097)})
			},
			"spec.responsePages.block.csp"},
		{"both csp and disableCSP",
			func(p *v1alpha1.SynapseProxy) {
				p.Spec.ResponsePages = pagesWith(&v1alpha1.ResponsePage{CSP: "default-src 'none'", DisableCSP: true})
			},
			"mutually exclusive"},
		{"a 254-character template key",
			func(p *v1alpha1.SynapseProxy) {
				p.Spec.ResponsePages = pagesWith(&v1alpha1.ResponsePage{HTML: strings.Repeat("k", 254)})
			},
			"spec.responsePages.block.html"},
		{"a 65-character tag",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Tags = []string{strings.Repeat("a", 65)} },
			"spec.tags"},
		{"a 65-character selector stem",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Tags = []string{strings.Repeat("a", 65) + "*"} },
			"spec.tags"},
		{"65 tags",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Tags = manyTags(65) },
			"spec.tags"},
		{"a duplicate tag",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Tags = []string{"web", "web"} },
			"Duplicate value"},
		{"an invalid exclude tag",
			func(p *v1alpha1.SynapseProxy) { p.Spec.ExcludeTags = []string{"Web"} },
			"spec.excludeTags"},
		{"65 exclude tags",
			func(p *v1alpha1.SynapseProxy) { p.Spec.ExcludeTags = manyTags(65) },
			"spec.excludeTags"},
		{"negative replicas",
			func(p *v1alpha1.SynapseProxy) { n := int32(-1); p.Spec.Replicas = &n },
			"spec.replicas in body should be greater than or equal to 0"},
		{"an unknown hostOwnership",
			func(p *v1alpha1.SynapseProxy) { p.Spec.HostOwnership = "Off" },
			"spec.hostOwnership"},
		{"a lower-case hostOwnership",
			func(p *v1alpha1.SynapseProxy) { p.Spec.HostOwnership = "none" },
			"spec.hostOwnership"},
		{"no listeners",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Listeners = []v1alpha1.Listener{} },
			"should have at least 1 items"},
		{"more than 16 listeners",
			func(p *v1alpha1.SynapseProxy) {
				for i := range 16 {
					p.Spec.Listeners = append(p.Spec.Listeners,
						v1alpha1.Listener{Name: fmt.Sprintf("l%d", i), Port: int32(8000 + i), Protocol: "HTTP"})
				}
			},
			"must have at most 16 items"},
		{"two listeners with one name",
			func(p *v1alpha1.SynapseProxy) {
				p.Spec.Listeners = append(p.Spec.Listeners, v1alpha1.Listener{Name: "http", Port: 8080, Protocol: "HTTP"})
			},
			"Duplicate value"},
		{"two listeners on one port",
			func(p *v1alpha1.SynapseProxy) {
				p.Spec.Listeners = append(p.Spec.Listeners, v1alpha1.Listener{Name: "again", Port: 80, Protocol: "HTTP"})
			},
			"listener ports must be unique"},
		{"no HTTP listener",
			func(p *v1alpha1.SynapseProxy) {
				p.Spec.Listeners = []v1alpha1.Listener{{Name: "https", Port: 443, Protocol: "TLS"}}
			},
			"at least one HTTP listener"},
		{"an unknown listener protocol",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Listeners[0].Protocol = "UDP" },
			"spec.listeners[0].protocol"},
		{"a lower-case listener protocol",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Listeners[0].Protocol = "http" },
			"spec.listeners[0].protocol"},
		{"listener port 0",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Listeners[0].Port = 0 },
			"spec.listeners[0].port"},
		{"a listener port above 65535",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Listeners[0].Port = 65536 },
			"spec.listeners[0].port"},
		{"a tcpMSS below 88",
			func(p *v1alpha1.SynapseProxy) { n := int32(87); p.Spec.Listeners[0].TCPMSS = &n },
			"spec.listeners[0].tcpMSS"},
		{"a tcpMSS above 32767",
			func(p *v1alpha1.SynapseProxy) { n := int32(32768); p.Spec.Listeners[0].TCPMSS = &n },
			"spec.listeners[0].tcpMSS"},
		{"threads of 0",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Server = serverThreads(intstr.FromInt32(0)) },
			"spec.server.threads"},
		{"threads of 1025",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Server = serverThreads(intstr.FromInt32(1025)) },
			"spec.server.threads"},
		{"threads of a string that is not auto",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Server = serverThreads(intstr.FromString("x")) },
			"spec.server.threads"},
		{"threads of the string \"0\"",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Server = serverThreads(intstr.FromString("0")) },
			"spec.server.threads"},
		{"threads of the string \"8\"",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Server = serverThreads(intstr.FromString("8")) },
			"spec.server.threads"},
		{"threads of the string \"AUTO\"",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Server = serverThreads(intstr.FromString("AUTO")) },
			"spec.server.threads"},
		{"threads of the string \" auto\"",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Server = serverThreads(intstr.FromString(" auto")) },
			"spec.server.threads"},
		{"an upstreamKeepalivePoolSize of 0",
			func(p *v1alpha1.SynapseProxy) {
				n := int32(0)
				p.Spec.Server = &v1alpha1.ProxyServerSpec{UpstreamKeepalivePoolSize: &n}
			},
			"spec.server.upstreamKeepalivePoolSize"},
		{"an upstreamKeepalivePoolSize of 65537",
			func(p *v1alpha1.SynapseProxy) {
				n := int32(65537)
				p.Spec.Server = &v1alpha1.ProxyServerSpec{UpstreamKeepalivePoolSize: &n}
			},
			"spec.server.upstreamKeepalivePoolSize"},
		{"listenerTasksPerFD of 0",
			func(p *v1alpha1.SynapseProxy) {
				n := int32(0)
				p.Spec.Server = &v1alpha1.ProxyServerSpec{ListenerTasksPerFD: &n}
			},
			"spec.server.listenerTasksPerFD"},
		{"listenerTasksPerFD of 65",
			func(p *v1alpha1.SynapseProxy) {
				n := int32(65)
				p.Spec.Server = &v1alpha1.ProxyServerSpec{ListenerTasksPerFD: &n}
			},
			"spec.server.listenerTasksPerFD"},
		{"hostNetwork with a NodePort Service",
			func(p *v1alpha1.SynapseProxy) {
				p.Spec.HostNetwork = true
				p.Spec.Service = &v1alpha1.ProxyServiceSpec{Type: corev1.ServiceTypeNodePort}
			},
			"hostNetwork needs a Service of type ClusterIP"},
		{"hostNetwork with a LoadBalancer Service",
			func(p *v1alpha1.SynapseProxy) {
				p.Spec.HostNetwork = true
				p.Spec.Service = &v1alpha1.ProxyServiceSpec{Type: corev1.ServiceTypeLoadBalancer}
			},
			"hostNetwork needs a Service of type ClusterIP"},
		{"an upper-case listener name",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Listeners[0].Name = "HTTP" },
			"spec.listeners[0].name"},
		{"a listener name longer than a port name",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Listeners[0].Name = "sixteen-chars-xx" },
			"spec.listeners[0].name"},
		{"the unsafe TLS grade",
			func(p *v1alpha1.SynapseProxy) { p.Spec.TLS = &v1alpha1.TLSSpec{Grade: "unsafe"} },
			"spec.tls.grade"},
		{"an unknown log level",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Logging = &v1alpha1.LoggingSpec{Level: "verbose"} },
			"spec.logging.level"},
		{"a name longer than 48 characters",
			func(p *v1alpha1.SynapseProxy) { p.Name = strings.Repeat("a", 49) },
			"at most 48 characters"},
		{"a name that is not a DNS label",
			func(p *v1alpha1.SynapseProxy) { p.Name = "9-starts-with-a-digit" },
			"DNS-1035"},
		{"a Service type that cannot front a proxy",
			func(p *v1alpha1.SynapseProxy) {
				p.Spec.Service = &v1alpha1.ProxyServiceSpec{Type: corev1.ServiceTypeExternalName}
			},
			"spec.service.type"},
		{"externalTrafficPolicy on a ClusterIP Service",
			func(p *v1alpha1.SynapseProxy) {
				p.Spec.Service = &v1alpha1.ProxyServiceSpec{ExternalTrafficPolicy: corev1.ServiceExternalTrafficPolicyLocal}
			},
			"externalTrafficPolicy needs"},
		{"an unknown externalTrafficPolicy",
			func(p *v1alpha1.SynapseProxy) {
				p.Spec.Service = &v1alpha1.ProxyServiceSpec{Type: corev1.ServiceTypeLoadBalancer, ExternalTrafficPolicy: "Sometimes"}
			},
			"spec.service.externalTrafficPolicy"},
		{"a repeated trusted proxy",
			func(p *v1alpha1.SynapseProxy) { p.Spec.TrustedProxies = []string{"10.0.0.0/8", "10.0.0.0/8"} },
			"Duplicate value"},
		{"an empty trusted proxy",
			func(p *v1alpha1.SynapseProxy) { p.Spec.TrustedProxies = []string{""} },
			"spec.trustedProxies[0]"},
		{"more than 64 trusted proxies",
			func(p *v1alpha1.SynapseProxy) {
				for i := range 65 {
					p.Spec.TrustedProxies = append(p.Spec.TrustedProxies, fmt.Sprintf("10.0.%d.0/24", i))
				}
			},
			"must have at most 64 items"},
		{"an API key reference without a Secret name",
			func(p *v1alpha1.SynapseProxy) {
				p.Spec.Platform = &v1alpha1.PlatformSpec{APIKeySecretRef: &v1alpha1.SecretKeyReference{Key: "API_KEY"}}
			},
			"spec.platform.apiKeySecretRef.name"},
		{"an API key reference without a key",
			func(p *v1alpha1.SynapseProxy) {
				p.Spec.Platform = &v1alpha1.PlatformSpec{APIKeySecretRef: &v1alpha1.SecretKeyReference{Name: "synapse-credentials"}}
			},
			"spec.platform.apiKeySecretRef.key"},
		{"a config that is not an object",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Config = &runtime.RawExtension{Raw: []byte(`"mode: proxy"`)} },
			"spec.config"},
		{"two volumes with one name",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Volumes = append(emptyVolumes(1), emptyVolumes(1)...) },
			"Duplicate value"},
		{"two mounts at one path",
			func(p *v1alpha1.SynapseProxy) {
				p.Spec.Volumes = emptyVolumes(2)
				p.Spec.VolumeMounts = []corev1.VolumeMount{{Name: "v0", MountPath: "/mnt/a"}, {Name: "v1", MountPath: "/mnt/a"}}
			},
			"Duplicate value"},
		{"17 volumes",
			func(p *v1alpha1.SynapseProxy) { p.Spec.Volumes = emptyVolumes(17) },
			"spec.volumes"},
		{"17 volume mounts",
			func(p *v1alpha1.SynapseProxy) {
				p.Spec.Volumes = emptyVolumes(1)
				for i := range 17 {
					p.Spec.VolumeMounts = append(p.Spec.VolumeMounts,
						corev1.VolumeMount{Name: "v0", MountPath: fmt.Sprintf("/mnt/%d", i)})
				}
			},
			"spec.volumeMounts"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := validProxy()
			tc.mutate(p)
			err := k8s.Create(context.Background(), p)
			if err == nil {
				_ = k8s.Delete(context.Background(), p)
				t.Fatal("accepted, want it rejected")
			}
			if !apierrors.IsInvalid(err) {
				t.Fatalf("error is not Invalid: %v", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("message does not mention %q:\n%v", tc.want, err)
			}
		})
	}
}

// Every rule above is a rule about the spec. An object with no spec at all
// would slip past all of them, and the typed client cannot show it: it always
// writes one.
func TestSynapseProxy_AcceptsTags(t *testing.T) {
	p := validProxy()
	p.Spec.Tags = append(manyTags(63), "web-*")
	p.Spec.ExcludeTags = []string{"a", "x_y-9", "prefix-*", strings.Repeat("a", 64), strings.Repeat("b", 64) + "*"}
	mustCreate(t, p)
}

func TestSynapseProxy_RejectsAnObjectWithoutASpec(t *testing.T) {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": v1alpha1.GroupVersion.String(),
		"kind":       "SynapseProxy",
		"metadata":   map[string]any{"name": validProxy().Name, "namespace": "default"},
	}}
	err := k8s.Create(context.Background(), obj)
	if err == nil {
		_ = k8s.Delete(context.Background(), obj)
		t.Fatal("accepted, want it rejected")
	}
	if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "spec") {
		t.Errorf("got %v, want an Invalid error naming spec", err)
	}
}

// The free-form config carries keys the typed spec does not model, so the API
// server must store it untouched rather than prune what it has no schema for.
func TestSynapseProxy_ConfigKeepsUnknownKeys(t *testing.T) {
	const raw = `{"proxy":{"h2c":true,"upstream":{"healthcheck":{"interval":5}}},"telemetry":{"enabled":false}}`
	p := validProxy()
	p.Spec.Config = &runtime.RawExtension{Raw: []byte(raw)}
	mustCreate(t, p)

	var got v1alpha1.SynapseProxy
	if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(p), &got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.Config == nil || string(got.Spec.Config.Raw) != raw {
		t.Errorf("config came back as %s, want %s", got.Spec.Config, raw)
	}
}

// Status is the controller's to write. A client that updates the object must
// not be able to change it, and a status write must not change the spec.
func TestSynapseProxy_StatusIsASubresource(t *testing.T) {
	ctx := context.Background()
	p := validProxy()
	mustCreate(t, p)

	p.Spec.Image = "example.test/synapse:2.0.0"
	p.Status.ConfigHash = "forged"
	if err := k8s.Update(ctx, p); err != nil {
		t.Fatal(err)
	}
	var got v1alpha1.SynapseProxy
	if err := k8s.Get(ctx, client.ObjectKeyFromObject(p), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.ConfigHash != "" {
		t.Errorf("an update of the object wrote status.configHash = %q", got.Status.ConfigHash)
	}

	got.Spec.Image = "example.test/synapse:3.0.0"
	got.Status.ConfigHash = "abc123"
	got.Status.Conditions = []metav1.Condition{{
		Type: "Ready", Status: metav1.ConditionTrue, Reason: "Applied",
		LastTransitionTime: metav1.Now(),
	}}
	if err := k8s.Status().Update(ctx, &got); err != nil {
		t.Fatalf("status update: %v", err)
	}
	var after v1alpha1.SynapseProxy
	if err := k8s.Get(ctx, client.ObjectKeyFromObject(p), &after); err != nil {
		t.Fatal(err)
	}
	if after.Status.ConfigHash != "abc123" || len(after.Status.Conditions) != 1 {
		t.Errorf("status not stored: %+v", after.Status)
	}
	if after.Spec.Image != "example.test/synapse:2.0.0" {
		t.Errorf("a status update changed spec.image to %q", after.Spec.Image)
	}

	// One condition per type: a second "Ready" is a writer bug, not a state.
	after.Status.Conditions = append(after.Status.Conditions, after.Status.Conditions[0])
	if err := k8s.Status().Update(ctx, &after); !apierrors.IsInvalid(err) {
		t.Errorf("two conditions of one type: got %v, want Invalid", err)
	}
}

// A controller reports what it knows when it knows it. No status field may be
// required, or the first write that leaves one out is refused: a proxy with
// no pods yet has nothing to say about replicas.
func TestSynapseProxy_StatusFieldsAreOptional(t *testing.T) {
	ctx := context.Background()
	p := validProxy()
	mustCreate(t, p)

	patch := client.MergeFrom(p.DeepCopy())
	p.Status.ConfigHash = "abc123"
	if err := k8s.Status().Patch(ctx, p, patch); err != nil {
		t.Fatalf("a status patch that sets one field: %v", err)
	}

	scale := &autoscalingv1.Scale{}
	if err := k8s.SubResource("scale").Get(ctx, p, scale); err != nil {
		t.Fatalf("get scale: %v", err)
	}
	if scale.Status.Replicas != 0 {
		t.Errorf("scale reports %d replicas for a proxy that has reported none", scale.Status.Replicas)
	}
}

// `kubectl scale` and the HorizontalPodAutoscaler go through this subresource.
func TestSynapseProxy_ScaleSubresource(t *testing.T) {
	ctx := context.Background()
	p := validProxy()
	mustCreate(t, p)

	p.Status.Replicas = 1
	p.Status.Selector = "synapse.gen0sec.com/proxy=" + p.Name
	if err := k8s.Status().Update(ctx, p); err != nil {
		t.Fatalf("status update: %v", err)
	}

	scale := &autoscalingv1.Scale{}
	if err := k8s.SubResource("scale").Get(ctx, p, scale); err != nil {
		t.Fatalf("get scale: %v", err)
	}
	if scale.Spec.Replicas != 1 || scale.Status.Replicas != 1 || scale.Status.Selector != p.Status.Selector {
		t.Errorf("scale = spec %d, status %d, selector %q", scale.Spec.Replicas, scale.Status.Replicas, scale.Status.Selector)
	}

	scale.Spec.Replicas = 4
	if err := k8s.SubResource("scale").Update(ctx, p, client.WithSubResourceBody(scale)); err != nil {
		t.Fatalf("update scale: %v", err)
	}
	var got v1alpha1.SynapseProxy
	if err := k8s.Get(ctx, client.ObjectKeyFromObject(p), &got); err != nil {
		t.Fatal(err)
	}
	if got.Spec.Replicas == nil || *got.Spec.Replicas != 4 {
		t.Errorf("replicas = %v after scaling to 4", got.Spec.Replicas)
	}
}

// A wrong JSONPath in a printer column is not an error anywhere: the column
// is just empty. So read the table `kubectl get` would print.
func TestSynapseProxy_PrinterColumns(t *testing.T) {
	ctx := context.Background()
	p := validProxy()
	// A namespace of its own, so the table has exactly one row; named after
	// the proxy, so the test can run more than once against one API server.
	p.Namespace = "columns-" + p.Name
	if err := k8s.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: p.Namespace}}); err != nil {
		t.Fatal(err)
	}
	mustCreate(t, p)
	p.Status = v1alpha1.SynapseProxyStatus{
		ConfigHash:    "abc123",
		Replicas:      1,
		ReadyReplicas: 1,
		Addresses:     []string{"203.0.113.10", "203.0.113.11"},
		Conditions: []metav1.Condition{{
			Type: "Ready", Status: metav1.ConditionTrue, Reason: "Applied",
			LastTransitionTime: metav1.Now(),
		}},
	}
	if err := k8s.Status().Update(ctx, p); err != nil {
		t.Fatalf("status update: %v", err)
	}

	dc, err := discovery.NewDiscoveryClientForConfig(restCfg)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := dc.RESTClient().Get().
		AbsPath("/apis", v1alpha1.GroupVersion.Group, v1alpha1.GroupVersion.Version, "namespaces", p.Namespace, "synapseproxies").
		SetHeader("Accept", "application/json;as=Table;v=v1;g=meta.k8s.io").
		Do(ctx).Raw()
	if err != nil {
		t.Fatalf("get table: %v", err)
	}
	var table metav1.Table
	if err := json.Unmarshal(raw, &table); err != nil {
		t.Fatal(err)
	}
	if len(table.Rows) != 1 {
		t.Fatalf("%d rows, want 1", len(table.Rows))
	}

	got := map[string]string{}
	wide := map[string]bool{}
	for i, col := range table.ColumnDefinitions {
		got[col.Name] = fmt.Sprint(table.Rows[0].Cells[i])
		wide[col.Name] = col.Priority != 0
	}
	want := map[string]string{
		"Name":      p.Name,
		"Ready":     "True",
		"Reason":    "Applied",
		"Desired":   "1",
		"Available": "1",
		"Address":   "203.0.113.10",
		"Image":     "example.test/synapse:1.0.0",
		"Config":    "abc123",
	}
	for name, cell := range want {
		if got[name] != cell {
			t.Errorf("column %s = %q, want %q", name, got[name], cell)
		}
	}
	if _, ok := got["Age"]; !ok {
		t.Error("no Age column")
	}
	for name, isWide := range wide {
		if want := name == "Image" || name == "Config"; isWide != want {
			t.Errorf("column %s: shown only with -o wide = %v, want %v", name, isWide, want)
		}
	}
}

func TestSynapseProxy_IsDiscoverableByShortNameAndCategory(t *testing.T) {
	dc, err := discovery.NewDiscoveryClientForConfig(restCfg)
	if err != nil {
		t.Fatal(err)
	}
	list, err := dc.ServerResourcesForGroupVersion(v1alpha1.GroupVersion.String())
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range list.APIResources {
		if r.Name != "synapseproxies" {
			continue
		}
		if r.Kind != "SynapseProxy" || !r.Namespaced {
			t.Errorf("kind %q namespaced %v", r.Kind, r.Namespaced)
		}
		if !slices.Contains(r.ShortNames, "synproxy") {
			t.Errorf("short names %v, want synproxy", r.ShortNames)
		}
		if !slices.Contains(r.Categories, "synapse") {
			t.Errorf("categories %v, want synapse", r.Categories)
		}
		return
	}
	t.Fatalf("synapseproxies not served; got %+v", list.APIResources)
}

func TestSynapseProxy_UpstreamTLS(t *testing.T) {
	t.Run("the CA key defaults to ca.crt", func(t *testing.T) {
		p := validProxy()
		p.Spec.UpstreamTLS = &v1alpha1.UpstreamTLSSpec{CASecretRef: &v1alpha1.CASecretReference{Name: "internal-ca"}}
		mustCreate(t, p)
		var got v1alpha1.SynapseProxy
		if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(p), &got); err != nil {
			t.Fatal(err)
		}
		if ref := got.Spec.UpstreamTLS.CASecretRef; ref == nil || ref.Key != "ca.crt" {
			t.Errorf("caSecretRef = %+v, want the key defaulted to ca.crt", ref)
		}
	})
	t.Run("verify alone is accepted", func(t *testing.T) {
		f := false
		p := validProxy()
		p.Spec.UpstreamTLS = &v1alpha1.UpstreamTLSSpec{Verify: &f}
		mustCreate(t, p)
	})
	t.Run("a CA reference without a Secret name is rejected", func(t *testing.T) {
		p := validProxy()
		p.Spec.UpstreamTLS = &v1alpha1.UpstreamTLSSpec{CASecretRef: &v1alpha1.CASecretReference{Key: "ca.crt"}}
		err := k8s.Create(context.Background(), p)
		if err == nil {
			_ = k8s.Delete(context.Background(), p)
			t.Fatal("accepted, want it rejected")
		}
		if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "spec.upstreamTLS.caSecretRef.name") {
			t.Errorf("got %v, want an Invalid error naming spec.upstreamTLS.caSecretRef.name", err)
		}
	})
}

func TestSynapseProxy_HSTS(t *testing.T) {
	create := func(h *v1alpha1.HSTSSpec) error {
		p := validProxy()
		p.Spec.HSTS = h
		err := k8s.Create(context.Background(), p)
		if err == nil {
			_ = k8s.Delete(context.Background(), p)
		}
		return err
	}
	accepted := map[string]*v1alpha1.HSTSSpec{
		"a max age alone":               {MaxAgeSeconds: 1},
		"preload at exactly one year":   {MaxAgeSeconds: 31536000, IncludeSubdomains: true, Preload: true},
		"a short age without preload":   {MaxAgeSeconds: 600, IncludeSubdomains: true},
		"preload with a longer max age": {MaxAgeSeconds: 63072000, IncludeSubdomains: true, Preload: true},
		"subdomains without preload":    {MaxAgeSeconds: 600, IncludeSubdomains: true},
		"a long age without subdomains": {MaxAgeSeconds: 63072000},
	}
	for name, h := range accepted {
		t.Run("accepts "+name, func(t *testing.T) {
			if err := create(h); err != nil {
				t.Errorf("rejected: %v", err)
			}
		})
	}
	rejected := map[string]*v1alpha1.HSTSSpec{
		"preload under a year":       {MaxAgeSeconds: 31535999, IncludeSubdomains: true, Preload: true},
		"preload without subdomains": {MaxAgeSeconds: 31536000, Preload: true},
		"a max age of zero":          {MaxAgeSeconds: 0},
	}
	for name, h := range rejected {
		t.Run("rejects "+name, func(t *testing.T) {
			err := create(h)
			if err == nil || !apierrors.IsInvalid(err) {
				t.Errorf("got %v, want an Invalid error", err)
			}
		})
	}
}

// routeDefaults keeps an explicit true apart from an unset field, and each
// field apart from the other.
func TestSynapseProxy_RouteDefaults(t *testing.T) {
	cases := map[string]*v1alpha1.RouteDefaultsSpec{
		"forwardedFor false":     {ForwardedFor: ptr.To(false)},
		"circuitBreaker false":   {CircuitBreaker: ptr.To(false)},
		"both false":             {ForwardedFor: ptr.To(false), CircuitBreaker: ptr.To(false)},
		"explicit true is kept":  {ForwardedFor: ptr.To(true), CircuitBreaker: ptr.To(true)},
		"an empty routeDefaults": {},
		"one on and one off":     {ForwardedFor: ptr.To(true), CircuitBreaker: ptr.To(false)},
	}
	for name, want := range cases {
		t.Run(name, func(t *testing.T) {
			p := validProxy()
			p.Spec.RouteDefaults = want
			if err := k8s.Create(context.Background(), p); err != nil {
				t.Fatalf("rejected: %v", err)
			}
			defer func() { _ = k8s.Delete(context.Background(), p) }()
			var got v1alpha1.SynapseProxy
			if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(p), &got); err != nil {
				t.Fatal(err)
			}
			g := got.Spec.RouteDefaults
			if g == nil {
				t.Fatal("routeDefaults was not stored")
			}
			same := func(a, b *bool) bool { return (a == nil) == (b == nil) && (a == nil || *a == *b) }
			if !same(g.ForwardedFor, want.ForwardedFor) || !same(g.CircuitBreaker, want.CircuitBreaker) {
				t.Errorf("stored %+v, want %+v", g, want)
			}
		})
	}
}

// passiveHealth is stored, and its bounds are those Synapse accepts.
func TestSynapseProxy_RouteDefaultsPassiveHealth(t *testing.T) {
	ok := map[string]*v1alpha1.PassiveHealthSpec{
		"both":          {MaxConnectFailures: ptr.To(int32(5)), EjectionSeconds: ptr.To(int32(60))},
		"zero failures": {MaxConnectFailures: ptr.To(int32(0))},
		"one second":    {EjectionSeconds: ptr.To(int32(1))},
		"a day":         {EjectionSeconds: ptr.To(int32(86400))},
		"empty":         {},
	}
	for name, want := range ok {
		t.Run("accepts "+name, func(t *testing.T) {
			p := validProxy()
			p.Spec.RouteDefaults = &v1alpha1.RouteDefaultsSpec{PassiveHealth: want}
			if err := k8s.Create(context.Background(), p); err != nil {
				t.Fatalf("rejected: %v", err)
			}
			defer func() { _ = k8s.Delete(context.Background(), p) }()
			var got v1alpha1.SynapseProxy
			if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(p), &got); err != nil {
				t.Fatal(err)
			}
			g := got.Spec.RouteDefaults.PassiveHealth
			if g == nil {
				t.Fatal("passiveHealth was not stored")
			}
			same := func(a, b *int32) bool { return (a == nil) == (b == nil) && (a == nil || *a == *b) }
			if !same(g.MaxConnectFailures, want.MaxConnectFailures) || !same(g.EjectionSeconds, want.EjectionSeconds) {
				t.Errorf("stored %+v, want %+v", g, want)
			}
		})
	}
	bad := map[string]*v1alpha1.PassiveHealthSpec{
		"negative failures": {MaxConnectFailures: ptr.To(int32(-1))},
		"zero seconds":      {EjectionSeconds: ptr.To(int32(0))},
		"over a day":        {EjectionSeconds: ptr.To(int32(86401))},
	}
	for name, spec := range bad {
		t.Run("refuses "+name, func(t *testing.T) {
			p := validProxy()
			p.Spec.RouteDefaults = &v1alpha1.RouteDefaultsSpec{PassiveHealth: spec}
			err := k8s.Create(context.Background(), p)
			if err == nil {
				_ = k8s.Delete(context.Background(), p)
				t.Fatal("accepted")
			}
			if !apierrors.IsInvalid(err) {
				t.Fatalf("error is not Invalid: %v", err)
			}
		})
	}
}

func proxySnippetOf(configMap string, keys ...string) *v1alpha1.SnippetPhase {
	return &v1alpha1.SnippetPhase{ConfigMapRef: v1alpha1.ObjectNameReference{Name: configMap}, Keys: keys}
}

func withFilters(p *v1alpha1.SnippetPhase) *v1alpha1.SnippetPhase {
	p.Filters = map[string]v1alpha1.FilterExpression{"scanner": "ids.score ge 50"}
	return p
}

func withInstructionLimit(p *v1alpha1.SnippetPhase, n int64) *v1alpha1.SnippetPhase {
	p.InstructionLimit = &n
	return p
}

func TestSynapseProxy_AcceptsSnippetSettings(t *testing.T) {
	p := validProxy()
	access, flow := proxySnippetOf("snips", "a.lua"), proxySnippetOf("snips", "f.lua")
	access.InstructionLimit, access.DeadlineMs, access.AllowBlock = ptr.To(int64(1)), ptr.To(int64(0)), ptr.To(false)
	flow.Filters = map[string]v1alpha1.FilterExpression{"scanner": "ids.score ge 50"}
	p.Spec.Snippet = &v1alpha1.ProxySnippet{AccessByAxon: access, FlowByAxon: flow}
	p.Spec.Snippet.Required, p.Spec.Snippet.MemoryLimitMB = ptr.To(true), ptr.To(int64(32))
	p.Spec.Snippet.SharedDicts = []v1alpha1.SharedDict{{Name: "seen", Entries: 10}}
	want := p.Spec.Snippet.DeepCopy()
	mustCreate(t, p)
	var got v1alpha1.SynapseProxy
	if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(p), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Spec.Snippet, want) {
		t.Errorf("spec.snippet did not round-trip:\n got %+v\nwant %+v", got.Spec.Snippet, want)
	}
}

func TestSynapseProxy_AcceptsSnippet(t *testing.T) {
	for name, snippet := range map[string]*v1alpha1.ProxySnippet{
		"both phases": {AccessByAxon: proxySnippetOf("snips", "a.lua"), FlowByAxon: proxySnippetOf("snips", "f.lua")},
		"access only": {AccessByAxon: proxySnippetOf("snips", manyTags(16)...)},
		"flow only":   {FlowByAxon: proxySnippetOf("snips", "f.lua")},
	} {
		t.Run(name, func(t *testing.T) {
			p := validProxy()
			p.Spec.Snippet = snippet
			want := snippet.DeepCopy()
			mustCreate(t, p)
			var got v1alpha1.SynapseProxy
			if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(p), &got); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got.Spec.Snippet, want) {
				t.Errorf("spec.snippet did not round-trip:\n got %+v\nwant %+v", got.Spec.Snippet, want)
			}
		})
	}
}

func TestSynapseProxy_RejectsSnippet(t *testing.T) {
	for _, tc := range []struct {
		name    string
		snippet *v1alpha1.ProxySnippet
		want    string
	}{
		{"a snippet with no phase", &v1alpha1.ProxySnippet{}, "set accessByAxon, flowByAxon or both"},
		{"an access phase with no keys", &v1alpha1.ProxySnippet{AccessByAxon: proxySnippetOf("snips", []string{}...)}, "should have at least 1 items"},
		{"a flow phase with no ConfigMap name", &v1alpha1.ProxySnippet{FlowByAxon: proxySnippetOf("", "a.lua")}, "spec.snippet.flowByAxon.configMapRef.name"},
		{"17 access keys", &v1alpha1.ProxySnippet{AccessByAxon: proxySnippetOf("snips", manyTags(17)...)}, "spec.snippet.accessByAxon.keys"},
		{"a duplicate flow key", &v1alpha1.ProxySnippet{FlowByAxon: proxySnippetOf("snips", "a.lua", "a.lua")}, "Duplicate value"},
		{"filters under the access phase", &v1alpha1.ProxySnippet{AccessByAxon: withFilters(proxySnippetOf("snips", "a.lua"))}, "filters are not supported under accessByAxon"},
		{"a zero access instruction limit", &v1alpha1.ProxySnippet{AccessByAxon: withInstructionLimit(proxySnippetOf("snips", "a.lua"), 0)}, "spec.snippet.accessByAxon.instructionLimit"},
		{"a zero memory limit", &v1alpha1.ProxySnippet{FlowByAxon: proxySnippetOf("snips", "f.lua"), SnippetSettings: v1alpha1.SnippetSettings{MemoryLimitMB: ptr.To(int64(0))}}, "spec.snippet.memoryLimitMB"},
		{"a reserved shared dict name", &v1alpha1.ProxySnippet{FlowByAxon: proxySnippetOf("snips", "f.lua"), SnippetSettings: v1alpha1.SnippetSettings{SharedDicts: []v1alpha1.SharedDict{{Name: "axon_x", Entries: 1}}}}, "axon_"},
		{"two shared dicts of one name", &v1alpha1.ProxySnippet{FlowByAxon: proxySnippetOf("snips", "f.lua"), SnippetSettings: v1alpha1.SnippetSettings{SharedDicts: []v1alpha1.SharedDict{{Name: "x", Entries: 1}, {Name: "x", Entries: 2}}}}, "Duplicate value"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := validProxy()
			p.Spec.Snippet = tc.snippet
			err := k8s.Create(context.Background(), p)
			if err == nil {
				_ = k8s.Delete(context.Background(), p)
				t.Fatal("accepted, want it rejected")
			}
			if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error does not mention %q:\n%v", tc.want, err)
			}
			if strings.Contains(err.Error(), "evaluating rule") {
				t.Errorf("rejected by a CEL evaluation error, not by the rule:\n%v", err)
			}
		})
	}
}

func TestSynapseProxy_ResponsePages(t *testing.T) {
	cases := map[string]*v1alpha1.ResponsePagesSpec{
		"a template key":       pagesWith(&v1alpha1.ResponsePage{HTML: "block.html"}),
		"a 253-character key":  pagesWith(&v1alpha1.ResponsePage{Text: strings.Repeat("k", 253)}),
		"a csp alone":          pagesWith(&v1alpha1.ResponsePage{CSP: "default-src 'none'; script-src 'nonce-{nonce}'"}),
		"a csp of 4096 bytes":  pagesWith(&v1alpha1.ResponsePage{CSP: strings.Repeat("a", 4096)}),
		"disableCSP alone":     pagesWith(&v1alpha1.ResponsePage{DisableCSP: true}),
		"a page with all keys": pagesWith(&v1alpha1.ResponsePage{HTML: "a", JSON: "b", Text: "c", CSP: "default-src 'none'"}),
		"every page": {
			ConfigMapRef:    v1alpha1.ObjectNameReference{Name: "pages"},
			Block:           &v1alpha1.ResponsePage{HTML: "a"},
			Deny:            &v1alpha1.ResponsePage{HTML: "a"},
			Challenge:       &v1alpha1.ResponsePage{HTML: "a"},
			ChallengeFailed: &v1alpha1.ResponsePage{HTML: "a"},
			RateLimited:     &v1alpha1.ResponsePage{HTML: "a"},
			Error:           &v1alpha1.ResponsePage{HTML: "a"},
			RequestError:    &v1alpha1.ResponsePage{HTML: "a"},
		},
	}
	for name, rp := range cases {
		t.Run(name, func(t *testing.T) {
			p := validProxy()
			p.Spec.ResponsePages = rp
			mustCreate(t, p)
		})
	}
}

func withTenantPages(rc *v1alpha1.ConfigCheckSpec) *v1alpha1.SynapseProxy {
	p := validProxy()
	p.Spec.ResponsePages = pagesWith(&v1alpha1.ResponsePage{HTML: "block.html"})
	p.Spec.ResponsePages.AllowTenantConfigMaps = true
	p.Spec.ConfigCheck = rc
	return p
}

func TestSynapseProxy_AcceptsTenantConfigMapsWithRoutesChecked(t *testing.T) {
	for name, rc := range map[string]*v1alpha1.ConfigCheckSpec{
		"the default policy": {Routes: true},
		"IfPossible":         {Routes: true, Policy: v1alpha1.ConfigCheckIfPossible},
		"Required":           {Routes: true, Policy: v1alpha1.ConfigCheckRequired},
	} {
		t.Run(name, func(t *testing.T) {
			mustCreate(t, withTenantPages(rc))
		})
	}
}

func TestSynapseProxy_RejectsTenantConfigMapsWithoutARoutesCheck(t *testing.T) {
	const want = "allowTenantConfigMaps needs configCheck.routes: true and a policy other than Off"
	for name, rc := range map[string]*v1alpha1.ConfigCheckSpec{
		"no configCheck":           nil,
		"routes unset":             {},
		"routes false":             {Routes: false, Policy: v1alpha1.ConfigCheckRequired},
		"policy Off":               {Routes: true, Policy: v1alpha1.ConfigCheckOff},
		"routes unset, policy Off": {Policy: v1alpha1.ConfigCheckOff},
	} {
		t.Run(name, func(t *testing.T) {
			p := withTenantPages(rc)
			err := k8s.Create(context.Background(), p)
			if err == nil {
				_ = k8s.Delete(context.Background(), p)
				t.Fatal("accepted, want it rejected")
			}
			if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), want) {
				t.Errorf("error does not mention %q:\n%v", want, err)
			}
			if strings.Contains(err.Error(), "evaluating rule") {
				t.Errorf("rejected by a CEL evaluation error, not by the rule:\n%v", err)
			}
		})
	}
}

func TestSynapseProxy_TenantConfigMapsOffNeedsNoRoutesCheck(t *testing.T) {
	p := withTenantPages(nil)
	p.Spec.ResponsePages.AllowTenantConfigMaps = false
	mustCreate(t, p)
}

func proxyOTLP(endpoint string, headers ...v1alpha1.OTLPHeader) func(*v1alpha1.SynapseProxy) {
	return func(p *v1alpha1.SynapseProxy) {
		p.Spec.Telemetry = &v1alpha1.ProxyTelemetrySpec{OTLP: &v1alpha1.OTLPSpec{Endpoint: endpoint, Headers: headers}}
	}
}

func TestSynapseProxy_AcceptsOTLPHeaders(t *testing.T) {
	p := validProxy()
	proxyOTLP("https://collector.example.test",
		v1alpha1.OTLPHeader{Name: "x-tenant", Value: "blue"},
		otlpSecretHeader("authorization"))(p)
	mustCreate(t, p)
	if p.Spec.Telemetry == nil || p.Spec.Telemetry.OTLP == nil || len(p.Spec.Telemetry.OTLP.Headers) != 2 {
		t.Errorf("spec.telemetry = %+v, want it kept", p.Spec.Telemetry)
	}

	bare := validProxy()
	proxyOTLP("https://collector.example.test")(bare)
	mustCreate(t, bare)
}

func TestSynapseProxy_RejectsOTLPHeaders(t *testing.T) {
	const url = "https://collector.example.test"
	both := otlpSecretHeader("authorization")
	both.Value = "Bearer x"
	cases := map[string]struct {
		mutate func(*v1alpha1.SynapseProxy)
		want   string
	}{
		"value and valueFrom": {proxyOTLP(url, both), "exactly one of value and valueFrom"},
		"neither value nor valueFrom": {proxyOTLP(url, v1alpha1.OTLPHeader{Name: "authorization"}),
			"exactly one of value and valueFrom"},
		"a name used twice": {proxyOTLP(url, otlpSecretHeader("authorization"),
			v1alpha1.OTLPHeader{Name: "authorization", Value: "x"}), "header names must be unique"},
		"a name used twice in another case": {proxyOTLP(url, otlpSecretHeader("authorization"),
			v1alpha1.OTLPHeader{Name: "Authorization", Value: "x"}), "header names must be unique"},
		"headers without an endpoint": {proxyOTLP("", otlpSecretHeader("authorization")),
			"headers needs endpoint"},
		"an empty name": {proxyOTLP(url, v1alpha1.OTLPHeader{Value: "x"}), "spec.telemetry.otlp.headers[0].name"},
		"a secretKeyRef without a key": {proxyOTLP(url, v1alpha1.OTLPHeader{Name: "a", ValueFrom: &v1alpha1.OTLPHeaderSource{
			SecretKeyRef: v1alpha1.SecretKeyReference{Name: "otlp"}}}), "secretKeyRef.key"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			p := validProxy()
			c.mutate(p)
			err := k8s.Create(context.Background(), p)
			if err == nil {
				_ = k8s.Delete(context.Background(), p)
				t.Fatal("accepted")
			}
			if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), c.want) {
				t.Errorf("err = %v, want Invalid with %q", err, c.want)
			}
		})
	}
}

func withCaptcha(mutate ...func(*v1alpha1.ProxyCaptchaSpec)) func(*v1alpha1.SynapseProxy) {
	return func(p *v1alpha1.SynapseProxy) {
		c := &v1alpha1.ProxyCaptchaSpec{
			Provider:           "turnstile",
			SiteKey:            "site-key",
			SecretKeySecretRef: &v1alpha1.SecretKeyReference{Name: "captcha", Key: "secret"},
			JWTSecretSecretRef: &v1alpha1.SecretKeyReference{Name: "captcha", Key: "jwt"},
		}
		for _, m := range mutate {
			m(c)
		}
		p.Spec.Captcha = c
	}
}

func siteKeyFromSecret(c *v1alpha1.ProxyCaptchaSpec) {
	c.SiteKey, c.SiteKeySecretRef = "", &v1alpha1.SecretKeyReference{Name: "captcha", Key: "site"}
}

func TestSynapseProxy_AcceptsCaptcha(t *testing.T) {
	for name, mutate := range map[string]func(*v1alpha1.SynapseProxy){
		"an inline site key":     withCaptcha(),
		"a site key in a Secret": withCaptcha(siteKeyFromSecret),
		"hcaptcha":               withCaptcha(func(c *v1alpha1.ProxyCaptchaSpec) { c.Provider = "hcaptcha" }),
		"recaptcha":              withCaptcha(func(c *v1alpha1.ProxyCaptchaSpec) { c.Provider = "recaptcha" }),
		"prosopo":                withCaptcha(func(c *v1alpha1.ProxyCaptchaSpec) { c.Provider = "prosopo" }),
	} {
		t.Run(name, func(t *testing.T) {
			p := validProxy()
			mutate(p)
			mustCreate(t, p)
			if p.Spec.Captcha == nil || p.Spec.Captcha.JWTSecretSecretRef.Key != "jwt" {
				t.Errorf("spec.captcha is %+v", p.Spec.Captcha)
			}
		})
	}
}

func TestSynapseProxy_RejectsCaptcha(t *testing.T) {
	const oneSiteKey = "exactly one of siteKey and siteKeySecretRef"
	cases := map[string]struct {
		mutate func(*v1alpha1.ProxyCaptchaSpec)
		want   string
	}{
		"both site keys": {func(c *v1alpha1.ProxyCaptchaSpec) {
			c.SiteKeySecretRef = &v1alpha1.SecretKeyReference{Name: "captcha", Key: "site"}
		}, oneSiteKey},
		"no site key": {func(c *v1alpha1.ProxyCaptchaSpec) { c.SiteKey = "" }, oneSiteKey},
		"a long site key": {func(c *v1alpha1.ProxyCaptchaSpec) { c.SiteKey = strings.Repeat("k", 257) },
			"spec.captcha.siteKey"},
		"no provider":         {func(c *v1alpha1.ProxyCaptchaSpec) { c.Provider = "" }, "spec.captcha.provider"},
		"an unknown provider": {func(c *v1alpha1.ProxyCaptchaSpec) { c.Provider = "friendlycaptcha" }, "spec.captcha.provider"},
		"a provider in capitals": {func(c *v1alpha1.ProxyCaptchaSpec) { c.Provider = "Turnstile" },
			"spec.captcha.provider"},
		"a secret key ref without a key": {func(c *v1alpha1.ProxyCaptchaSpec) { c.SecretKeySecretRef.Key = "" },
			"spec.captcha.secretKeySecretRef.key"},
		"a jwt ref without a name": {func(c *v1alpha1.ProxyCaptchaSpec) { c.JWTSecretSecretRef.Name = "" },
			"spec.captcha.jwtSecretSecretRef.name"},
		"no secret key ref": {func(c *v1alpha1.ProxyCaptchaSpec) { c.SecretKeySecretRef = nil },
			"secretKeySecretRef is required"},
		"no jwt ref": {func(c *v1alpha1.ProxyCaptchaSpec) { c.JWTSecretSecretRef = nil },
			"jwtSecretSecretRef is required"},
		"a base URL for another provider": {func(c *v1alpha1.ProxyCaptchaSpec) { c.BaseURL = "https://captcha.example.com" },
			"baseURL is only for provider gen0sec"},
		"a site key ref without a key": {func(c *v1alpha1.ProxyCaptchaSpec) {
			siteKeyFromSecret(c)
			c.SiteKeySecretRef.Key = ""
		}, "spec.captcha.siteKeySecretRef.key"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			p := validProxy()
			withCaptcha(c.mutate)(p)
			err := k8s.Create(context.Background(), p)
			if err == nil {
				_ = k8s.Delete(context.Background(), p)
				t.Fatal("accepted")
			}
			if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), c.want) {
				t.Errorf("err = %v, want Invalid with %q", err, c.want)
			}
		})
	}
}

// gen0sec is a gen0sec captcha whose keys Synapse fetches with the platform
// API key.
func gen0sec(mutate ...func(*v1alpha1.ProxyCaptchaSpec)) func(*v1alpha1.SynapseProxy) {
	return func(p *v1alpha1.SynapseProxy) {
		c := &v1alpha1.ProxyCaptchaSpec{Provider: "gen0sec"}
		for _, m := range mutate {
			m(c)
		}
		p.Spec.Captcha = c
		p.Spec.Platform = &v1alpha1.PlatformSpec{APIKeySecretRef: &v1alpha1.SecretKeyReference{Name: "platform", Key: "api-key"}}
	}
}

func staticKeys(c *v1alpha1.ProxyCaptchaSpec) {
	c.SiteKey = "site-key"
	c.SecretKeySecretRef = &v1alpha1.SecretKeyReference{Name: "captcha", Key: "secret"}
	c.JWTSecretSecretRef = &v1alpha1.SecretKeyReference{Name: "captcha", Key: "jwt"}
}

func baseURL(url string) func(*v1alpha1.ProxyCaptchaSpec) {
	return func(c *v1alpha1.ProxyCaptchaSpec) { c.BaseURL = url }
}

func noPlatform(mutate func(*v1alpha1.SynapseProxy)) func(*v1alpha1.SynapseProxy) {
	return func(p *v1alpha1.SynapseProxy) {
		mutate(p)
		p.Spec.Platform = nil
	}
}

func TestSynapseProxy_AcceptsGen0secCaptcha(t *testing.T) {
	cases := map[string]func(*v1alpha1.SynapseProxy){
		"no keys":                           gen0sec(),
		"all three keys":                    gen0sec(staticKeys),
		"all three keys without platform":   noPlatform(gen0sec(staticKeys)),
		"a site key in a Secret":            gen0sec(staticKeys, siteKeyFromSecret),
		"a base URL with fetched keys":      gen0sec(baseURL("https://challenge.gen0sec.com")),
		"a base URL with a port and path":   gen0sec(staticKeys, baseURL("https://captcha.example.com:8443/captcha/")),
		"a base URL on localhost":           gen0sec(staticKeys, baseURL("http://localhost:3000")),
		"a base URL on 127.0.0.1":           gen0sec(staticKeys, baseURL("http://127.0.0.1:3000/")),
		"a base URL on the IPv6 loopback":   gen0sec(staticKeys, baseURL("http://[::1]:3000")),
		"an https base URL on an IPv6 host": gen0sec(staticKeys, baseURL("https://[2001:db8::1]")),
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			p := validProxy()
			mutate(p)
			mustCreate(t, p)
		})
	}
}

func TestSynapseProxy_RejectsGen0secCaptcha(t *testing.T) {
	const allOrNone = "provider gen0sec takes all three keys or none"
	const needsAPIKey = "needs spec.platform.apiKeySecretRef"
	const badURL = "baseURL must be an https URL"
	type rejected struct {
		mutate func(*v1alpha1.SynapseProxy)
		want   string
	}
	keys := func(mutate func(*v1alpha1.ProxyCaptchaSpec)) rejected {
		return rejected{gen0sec(staticKeys, mutate), allOrNone}
	}
	only := func(mutate func(*v1alpha1.ProxyCaptchaSpec)) rejected {
		return rejected{gen0sec(mutate), allOrNone}
	}
	cases := map[string]rejected{
		"no site key":   keys(func(c *v1alpha1.ProxyCaptchaSpec) { c.SiteKey = "" }),
		"no secret key": keys(func(c *v1alpha1.ProxyCaptchaSpec) { c.SecretKeySecretRef = nil }),
		"no jwt secret": keys(func(c *v1alpha1.ProxyCaptchaSpec) { c.JWTSecretSecretRef = nil }),
		"both site keys": keys(func(c *v1alpha1.ProxyCaptchaSpec) {
			c.SiteKeySecretRef = &v1alpha1.SecretKeyReference{Name: "captcha", Key: "site"}
		}),
		"only a site key":     only(func(c *v1alpha1.ProxyCaptchaSpec) { c.SiteKey = "site-key" }),
		"only a site key ref": only(siteKeyFromSecret),
		"only a secret key": only(func(c *v1alpha1.ProxyCaptchaSpec) {
			c.SecretKeySecretRef = &v1alpha1.SecretKeyReference{Name: "captcha", Key: "secret"}
		}),
		"only a jwt secret": only(func(c *v1alpha1.ProxyCaptchaSpec) {
			c.JWTSecretSecretRef = &v1alpha1.SecretKeyReference{Name: "captcha", Key: "jwt"}
		}),
		"no keys and no platform": {noPlatform(gen0sec()), needsAPIKey},
		"no keys and no API key": {func(p *v1alpha1.SynapseProxy) {
			gen0sec()(p)
			p.Spec.Platform = &v1alpha1.PlatformSpec{}
		}, needsAPIKey},
	}
	for name, url := range map[string]string{
		"plain http":                 "http://captcha.example.com",
		"http on a localhost suffix": "http://localhost.example.com",
		"http on a 127 suffix":       "http://127.0.0.1.example.com",
		"another scheme":             "ftp://captcha.example.com",
		"no scheme":                  "captcha.example.com",
		"no host":                    "https://",
		"userinfo":                   "https://user:pass@captcha.example.com",
		"userinfo on localhost":      "http://localhost@captcha.example.com",
		"a query":                    "https://captcha.example.com?a=1",
		"a fragment":                 "https://captcha.example.com/#a",
		"a space":                    "https://captcha.example.com/a b",
	} {
		cases["a base URL with "+name] = rejected{gen0sec(baseURL(url)), badURL}
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			p := validProxy()
			c.mutate(p)
			err := k8s.Create(context.Background(), p)
			if err == nil {
				_ = k8s.Delete(context.Background(), p)
				t.Fatal("accepted")
			}
			if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), c.want) {
				t.Errorf("err = %v, want Invalid with %q", err, c.want)
			}
		})
	}
}
