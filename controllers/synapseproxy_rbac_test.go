package controllers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// What the operator is granted to run the SynapseProxy controllers. Nothing
// generates this file and nothing in the code refers to it, so the tests here
// are what holds the two together. The controllers run as the ServiceAccount
// it binds, against a real API server. Holding the role, they must be refused
// nothing, and read everything it lets them read; with any one of its writes
// taken away, they must be refused something.
const (
	proxyRoleManifest    = "../config/proxy-controller/rbac.yaml"
	operatorRoleManifest = "../config/rbac.yaml"
)

var rbacTestRuns atomic.Int64

var (
	gatewayAPIOnce sync.Once
	gatewayAPIIs   bool
)

// gatewayAPIServed reports whether the test API server has the Gateway API.
// It takes the CRDs only when it is new enough for them.
func gatewayAPIServed(t *testing.T) bool {
	t.Helper()
	gatewayAPIOnce.Do(func() {
		cfg := apiServer(t)
		httpClient, err := rest.HTTPClientFor(cfg)
		if err != nil {
			t.Fatal(err)
		}
		mapper, err := apiutil.NewDynamicRESTMapper(cfg, httpClient)
		if err != nil {
			t.Fatal(err)
		}
		if gatewayAPIIs, err = GatewayAPIServed(mapper); err != nil {
			t.Fatal(err)
		}
	})
	return gatewayAPIIs
}

// needsGatewayAPI says a grant is there for the Gateway API only, and so is
// one the operator has no use for on a cluster without it.
func needsGatewayAPI(g grant) bool {
	return g.group == gwv1.GroupName || (g.group == "" && g.resource == "namespaces")
}

// readManifest returns the documents of a YAML file, by kind.
func readManifest(t *testing.T, path string) map[string][]byte {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	docs := map[string][]byte{}
	dec := utilyaml.NewYAMLOrJSONDecoder(f, 4096)
	for {
		var doc runtime.RawExtension
		if err := dec.Decode(&doc); errors.Is(err, io.EOF) {
			return docs
		} else if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		var kind metav1.TypeMeta
		if err := json.Unmarshal(doc.Raw, &kind); err != nil || kind.Kind == "" {
			continue
		}
		if docs[kind.Kind] != nil {
			t.Fatalf("%s holds more than one %s", path, kind.Kind)
		}
		docs[kind.Kind] = doc.Raw
	}
}

func loadProxyRole(t *testing.T) (*rbacv1.ClusterRole, *rbacv1.ClusterRoleBinding) {
	t.Helper()
	return loadRole(t, proxyRoleManifest)
}

// loadRole reads a manifest that holds a ClusterRole and its binding, and
// nothing else.
func loadRole(t *testing.T, path string) (*rbacv1.ClusterRole, *rbacv1.ClusterRoleBinding) {
	t.Helper()
	docs := readManifest(t, path)
	role, binding := &rbacv1.ClusterRole{}, &rbacv1.ClusterRoleBinding{}
	for kind, into := range map[string]any{"ClusterRole": role, "ClusterRoleBinding": binding} {
		if docs[kind] == nil {
			t.Fatalf("%s holds no %s", path, kind)
		}
		if err := json.Unmarshal(docs[kind], into); err != nil {
			t.Fatalf("%s: %s: %v", path, kind, err)
		}
	}
	if len(docs) != 2 {
		t.Fatalf("%s holds more than the role and its binding", path)
	}
	return role, binding
}

// A grant is one thing a role allows: a verb on a resource.
//
// Reading is one grant, not three. An informer asks for list and watch, or
// for watch alone from a server that streams the list, so which of the two is
// used depends on the cluster; and whoever may list a resource can read every
// object of it anyway, so get adds nothing.
type grant struct{ group, resource, verb string }

const readGrant = "read"

var readVerbs = []string{"get", "list", "watch"}

func (g grant) String() string {
	if g.group == "" {
		return g.verb + " " + g.resource
	}
	return g.verb + " " + g.resource + "." + g.group
}

func (g grant) verbs() []string {
	if g.verb == readGrant {
		return readVerbs
	}
	return []string{g.verb}
}

// grantsOf flattens a role into its grants. It refuses what would make that
// lossy: wildcards, resource names, and get, list and watch not kept together.
func grantsOf(t *testing.T, role *rbacv1.ClusterRole) []grant {
	t.Helper()
	var out []grant
	add := func(g grant) {
		if slices.Contains(out, g) {
			t.Errorf("%s is granted twice", g)
		}
		out = append(out, g)
	}
	for _, rule := range role.Rules {
		if len(rule.ResourceNames) > 0 || len(rule.NonResourceURLs) > 0 {
			t.Fatalf("a rule with resourceNames or nonResourceURLs is not something these tests understand: %+v", rule)
		}
		for _, group := range rule.APIGroups {
			for _, resource := range rule.Resources {
				reads := 0
				for _, verb := range rule.Verbs {
					switch {
					case group == "*" || resource == "*" || verb == "*":
						t.Fatalf("a wildcard grants what nobody listed: %+v", rule)
					case slices.Contains(readVerbs, verb):
						reads++
					default:
						add(grant{group, resource, verb})
					}
				}
				switch reads {
				case 0:
				case len(readVerbs):
					add(grant{group, resource, readGrant})
				default:
					t.Errorf("%s in %q: get, list and watch go together or not at all", resource, group)
				}
			}
		}
	}
	return out
}

// ownCopy is the manifest's role, with its rules and nothing else, under a
// name and a ServiceAccount of its own. The manifest's names are shared by
// every test that loads it, and a grant bound to them stays in the API server
// for the tests that follow: one that holds a second role would pass on the
// strength of the first.
func ownCopy(t *testing.T, role *rbacv1.ClusterRole) (*rbacv1.ClusterRole, *rbacv1.ClusterRoleBinding) {
	t.Helper()
	name := fmt.Sprintf("held-%d", rbacTestRuns.Add(1))
	own := &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: name}, Rules: role.DeepCopy().Rules}
	return own, bindingOf(name)
}

func roleOf(name string, grants []grant) *rbacv1.ClusterRole {
	role := &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: name}}
	for _, g := range grants {
		role.Rules = append(role.Rules, rbacv1.PolicyRule{
			APIGroups: []string{g.group}, Resources: []string{g.resource}, Verbs: g.verbs(),
		})
	}
	return role
}

func bindingOf(name string) *rbacv1.ClusterRoleBinding {
	return &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: name},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: "synapse-os", Name: name}},
	}
}

// asked is what one client asked of the API server: the resources it listed
// or watched, and the requests it was refused, as "METHOD /path".
type asked struct {
	mu      sync.Mutex
	read    map[grant]bool
	refused []string
}

func (a *asked) record(req *http.Request, status int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	switch {
	case status == http.StatusForbidden:
		a.refused = append(a.refused, req.Method+" "+req.URL.Path)
	case status == http.StatusOK && req.Method == http.MethodGet:
		if group, resource, ok := collectionOf(req.URL.Path); ok {
			a.read[grant{group, resource, readGrant}] = true
		}
	}
}

func (a *asked) refusals() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.refused)
}

// forget drops the refusals recorded so far, and returns them.
func (a *asked) forget() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	was := a.refused
	a.refused = nil
	return was
}

func (a *asked) didRead(g grant) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.read[g]
}

// collectionOf names the resource a path is the collection of, in one
// namespace or in all of them: what a list or a watch asks for.
func collectionOf(path string) (group, resource string, ok bool) {
	parts := strings.Split(strings.Trim(path, "/"), "/")
	switch {
	case len(parts) > 2 && parts[0] == "api":
		parts = parts[2:]
	case len(parts) > 3 && parts[0] == "apis":
		group, parts = parts[1], parts[3:]
	default:
		return "", "", false
	}
	if len(parts) == 3 && parts[0] == "namespaces" {
		parts = parts[2:]
	}
	return group, parts[0], len(parts) == 1
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func rbacAdmin(t *testing.T) client.Client {
	t.Helper()
	k8s, err := client.New(apiServer(t), client.Options{Scheme: proxyTestScheme(t)})
	if err != nil {
		t.Fatal(err)
	}
	return k8s
}

// operatorHolding returns a client configuration for the ServiceAccount the
// binding names, holding the role and nothing else, and the record of what it
// asks. The record sits in the transport, so it sees every request: the
// informers' and the event recorder's as well as the reconcilers'.
func operatorHolding(t *testing.T, admin client.Client, role *rbacv1.ClusterRole, binding *rbacv1.ClusterRoleBinding, withheld ...grant) (*rest.Config, *asked) {
	t.Helper()
	ctx := context.Background()
	for _, obj := range []client.Object{role.DeepCopy(), binding.DeepCopy()} {
		err := admin.Create(ctx, obj)
		if apierrors.IsAlreadyExists(err) {
			// A repeated run: the manifest's own names are not unique.
			existing := obj.DeepCopyObject().(client.Object)
			if err = admin.Get(ctx, client.ObjectKeyFromObject(obj), existing); err == nil {
				obj.SetResourceVersion(existing.GetResourceVersion())
				err = admin.Update(ctx, obj)
			}
		}
		if err != nil {
			t.Fatalf("%T %s: %v", obj, obj.GetName(), err)
		}
	}
	if len(binding.Subjects) != 1 || binding.Subjects[0].Kind != rbacv1.ServiceAccountKind {
		t.Fatalf("the binding is to %+v, want one ServiceAccount", binding.Subjects)
	}
	sa := binding.Subjects[0]
	user := "system:serviceaccount:" + sa.Namespace + ":" + sa.Name

	may := func(g grant) bool {
		resource, subresource, _ := strings.Cut(g.resource, "/")
		review := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
			User:   user,
			Groups: []string{"system:serviceaccounts", "system:serviceaccounts:" + sa.Namespace, "system:authenticated"},
			ResourceAttributes: &authorizationv1.ResourceAttributes{
				Group: g.group, Resource: resource, Subresource: subresource, Verb: g.verbs()[len(g.verbs())-1],
			},
		}}
		if err := admin.Create(ctx, review); err != nil {
			t.Fatal(err)
		}
		return review.Status.Allowed
	}
	// The API server learns of a role and its binding a moment after they
	// are written. A controller started before that is refused everything.
	held := grantsOf(t, role)
	eventually(t, "the role takes effect", func() string {
		for _, g := range held {
			if !may(g) {
				return user + " may not " + g.String()
			}
		}
		return ""
	})
	for _, g := range withheld {
		if may(g) {
			t.Fatalf("%s may %s without the role granting it", user, g)
		}
	}

	seen := &asked{read: map[grant]bool{}}
	cfg := rest.CopyConfig(apiServer(t))
	cfg.Impersonate = rest.ImpersonationConfig{UserName: user}
	cfg.Wrap(func(next http.RoundTripper) http.RoundTripper {
		return roundTripper(func(req *http.Request) (*http.Response, error) {
			resp, err := next.RoundTrip(req)
			if err == nil {
				seen.record(req, resp.StatusCode)
			}
			return resp, err
		})
	})
	return cfg, seen
}

// runProxyControllers starts both of a SynapseProxy's controllers as whoever
// cfg acts as: on the whole cluster, as the operator runs, or on the one
// namespace given. The returned function stops them and gives the manager's
// error.
func runProxyControllers(t *testing.T, cfg *rest.Config, namespace ...string) (stop func() error) {
	t.Helper()
	return runProxyControllersWith(t, cfg, "", namespace...)
}

// runProxyControllersWith is runProxyControllers where the access to Jobs has
// been looked at, and found missing what jobsMissing says.
func runProxyControllersWith(t *testing.T, cfg *rest.Config, jobsMissing string, namespace ...string) (stop func() error) {
	t.Helper()
	options := ctrl.Options{
		Scheme:                 proxyTestScheme(t),
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Controller:             config.Controller{SkipNameValidation: ptr(true)},
	}
	limitedTo := ""
	for _, ns := range namespace {
		options.Cache.DefaultNamespaces = map[string]cache.Config{ns: {}}
		limitedTo = ns
	}
	mgr, err := ctrl.NewManager(cfg, options)
	if err != nil {
		t.Fatal(err)
	}
	// As the operator registers them, so that the role is tested against
	// what the operator runs.
	if err := SetupProxyControllers(context.Background(), mgr, "cluster.local", limitedTo, jobsMissing); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- mgr.Start(ctx) }()
	var once sync.Once
	var stopErr error
	stop = func() error {
		once.Do(func() {
			cancel()
			stopErr = <-stopped
		})
		return stopErr
	}
	t.Cleanup(func() { _ = stop() })
	return stop
}

// proxyStory takes one SynapseProxy through everything the two controllers
// do for it. The test plays the rest of the cluster: the user, the load
// balancer, the certificate issuer. Each step ends by waiting for what the
// controllers owe in return.
type proxyStory struct {
	t        *testing.T
	ctx      context.Context
	k8s      client.Client
	ns       string
	operator *asked
	// noGateways leaves the Gateway API out of the story, also where the
	// cluster has it.
	noGateways bool
}

// wait polls until done returns "", and reports true; or until the operator
// has been refused something, and reports false.
func (s *proxyStory) wait(what string, done func() string) bool {
	s.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		if len(s.operator.refusals()) > 0 {
			return false
		}
		reason := done()
		if reason == "" {
			return true
		}
		if time.Now().After(deadline) {
			s.t.Fatalf("%s: %s", what, reason)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (s *proxyStory) create(obj client.Object) {
	s.t.Helper()
	if err := s.k8s.Create(s.ctx, obj); err != nil {
		s.t.Fatalf("create %T %s: %v", obj, obj.GetName(), err)
	}
}

// events counts the events of one reason about one object, repeats included.
func (s *proxyStory) events(kind, name, reason string) int32 {
	s.t.Helper()
	var list corev1.EventList
	if err := s.k8s.List(s.ctx, &list, client.InNamespace(s.ns)); err != nil {
		s.t.Fatal(err)
	}
	var n int32
	for _, e := range list.Items {
		if e.InvolvedObject.Kind == kind && e.InvolvedObject.Name == name && (reason == "" || e.Reason == reason) {
			n += max(e.Count, 1)
		}
	}
	return n
}

// run reports whether the story reached its end. It stops early, with false,
// as soon as the operator is refused anything.
func (s *proxyStory) run() bool {
	s.t.Helper()
	get := func(name string, into client.Object) string {
		if err := s.k8s.Get(s.ctx, client.ObjectKey{Namespace: s.ns, Name: name}, into); err != nil {
			return err.Error()
		}
		return ""
	}
	configSecret := func() (string, string) {
		var d appsv1.Deployment
		if reason := get("edge", &d); reason != "" {
			return "", reason
		}
		return volumeNamed(s.t, &d, "config").Secret.SecretName, ""
	}

	// A proxy with everything around it that the controllers read: the
	// Secret its API key is in, a class that binds an Ingress to it, that
	// Ingress's backend and its certificate.
	s.create(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: s.ns}})
	s.create(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: s.ns, Name: "creds"},
		Data:       map[string][]byte{"API_KEY": []byte("k-1")},
	})
	s.create(&corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Namespace: s.ns, Name: "app"},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": "app"},
			Ports:    []corev1.ServicePort{{Port: 80, TargetPort: intstr.FromInt32(8080)}},
		},
	})
	tls := tlsSecret(s.ns, "shop-tls", "CRT", "KEY")
	s.create(tls)
	edge := &synapsev1alpha1.SynapseProxy{
		ObjectMeta: metav1.ObjectMeta{Namespace: s.ns, Name: "edge"},
		Spec: synapsev1alpha1.SynapseProxySpec{
			Image:     "example.test/synapse:1.0.0",
			Listeners: []synapsev1alpha1.Listener{{Name: "http", Port: 80, Protocol: "HTTP"}},
			Service:   &synapsev1alpha1.ProxyServiceSpec{Type: corev1.ServiceTypeLoadBalancer},
			Platform: &synapsev1alpha1.PlatformSpec{
				APIKeySecretRef: &synapsev1alpha1.SecretKeyReference{Name: "creds", Key: "API_KEY"},
			},
		},
	}
	class := classFor(s.ns, edge)
	s.create(class)
	ing := routedIngress("shop", ptr(s.ns), "shop.example.com")
	ing.Namespace = s.ns
	ing.Spec.Rules[0].HTTP.Paths[0].PathType = ptr(networkingv1.PathTypePrefix)
	ing.Spec.TLS = []networkingv1.IngressTLS{{Hosts: []string{"shop.example.com"}, SecretName: "shop-tls"}}
	s.create(ing)
	s.create(edge)
	leftovers := []client.Object{edge, ing, class}

	// And the same through the Gateway API, where the cluster has it: a
	// class that names the proxy, a Gateway of it and a route.
	gatewayAPI := gatewayAPIServed(s.t) && !s.noGateways
	var (
		gwClassObj = gwClass(s.ns, s.ns, "edge")
		gw         = gateway(s.ns, "web", httpListener("http", 80, "gw.example.com"))
		route      = httpRoute("gw", nil, to("app"))
	)
	if gatewayAPI {
		gwClassObj.Generation, gw.Generation, route.Generation = 0, 0, 0
		gw.Spec.GatewayClassName = gwv1.ObjectName(s.ns)
		route.Namespace, route.CreationTimestamp = s.ns, metav1.Time{}
		route.Spec.ParentRefs = []gwv1.ParentReference{{Name: "web"}}
		s.create(&gwClassObj)
		s.create(&gw)
		s.create(&route)
		leftovers = append(leftovers, &route, &gw, &gwClassObj)
	}

	// The API server is shared, and every later test that runs these
	// controllers on the whole cluster would take this proxy on as well. Its
	// two Services go too: nothing here collects what a deleted proxy owned,
	// and the server has a few hundred addresses to give out, for every test
	// and every repeat of one.
	s.t.Cleanup(func() {
		services := []client.Object{
			&corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: s.ns, Name: "app"}},
			&corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: s.ns, Name: "edge"}},
		}
		for _, obj := range append(leftovers, services...) {
			if err := s.k8s.Delete(s.ctx, obj); client.IgnoreNotFound(err) != nil {
				s.t.Errorf("delete %T %s: %v", obj, obj.GetName(), err)
			}
		}
	})

	s.playKubelet()

	first := ""
	if !s.wait("the proxy's objects are written, and both controllers have said so", func() string {
		var reason string
		if first, reason = configSecret(); reason != "" {
			return reason
		}
		var p synapsev1alpha1.SynapseProxy
		if reason := get("edge", &p); reason != "" {
			return reason
		}
		switch {
		case p.Status.ConfigHash == "":
			return "the proxy has no status yet"
		case s.events("SynapseProxy", "edge", "") == 0:
			return "no event about the proxy"
		case s.events("Ingress", "shop", "Programmed") == 0:
			return "no event about the Ingress"
		}
		if !gatewayAPI {
			return ""
		}
		// Each of the three is told what became of it.
		if err := s.k8s.Get(s.ctx, client.ObjectKeyFromObject(&gwClassObj), &gwClassObj); err != nil {
			return err.Error()
		}
		if reason := get("web", &gw); reason != "" {
			return reason
		}
		if reason := get("gw", &route); reason != "" {
			return reason
		}
		accepted := func(conditions []metav1.Condition) bool {
			return meta.IsStatusConditionTrue(conditions, "Accepted")
		}
		switch {
		case !accepted(gwClassObj.Status.Conditions):
			return "the GatewayClass is not accepted"
		case !accepted(gw.Status.Conditions) || len(gw.Status.Listeners) != 1:
			return fmt.Sprintf("the Gateway's status is %+v", gw.Status)
		case len(route.Status.Parents) != 1 || !accepted(route.Status.Parents[0].Conditions):
			return fmt.Sprintf("the route's status is %+v", route.Status)
		}
		return ""
	}) {
		return false
	}

	// The load balancer gives the proxy's Service an address.
	var svc corev1.Service
	if reason := get("edge", &svc); reason != "" {
		s.t.Fatal(reason)
	}
	changeStatus(s.t, s.k8s, &svc, func() {
		svc.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{{IP: "203.0.113.10"}}
	})
	if !s.wait("the address is on the proxy and on its Ingress", func() string {
		var p synapsev1alpha1.SynapseProxy
		if reason := get("edge", &p); reason != "" {
			return reason
		}
		var got networkingv1.Ingress
		if reason := get("shop", &got); reason != "" {
			return reason
		}
		switch {
		case !slices.Contains(p.Status.Addresses, "203.0.113.10"):
			return fmt.Sprintf("the proxy's addresses are %v", p.Status.Addresses)
		case len(got.Status.LoadBalancer.Ingress) != 1 || got.Status.LoadBalancer.Ingress[0].IP != "203.0.113.10":
			return fmt.Sprintf("the Ingress's addresses are %+v", got.Status.LoadBalancer.Ingress)
		}
		return ""
	}) {
		return false
	}

	// The user changes the spec: a new configuration, and the old one goes.
	change(s.t, s.k8s, edge, func() {
		edge.Spec.Logging = &synapsev1alpha1.LoggingSpec{Level: "debug"}
	})
	if !s.wait("the pods get a new configuration and the old one is removed", func() string {
		now, reason := configSecret()
		switch {
		case reason != "":
			return reason
		case now == first:
			return "the pods still mount " + now
		}
		err := s.k8s.Get(s.ctx, client.ObjectKey{Namespace: s.ns, Name: first}, &corev1.Secret{})
		if !apierrors.IsNotFound(err) {
			return fmt.Sprintf("the old configuration %s is still there (%v)", first, err)
		}
		return ""
	}) {
		return false
	}

	// The Ingress changes without changing how many routes there are, so
	// the event about it is the one already raised, once more.
	change(s.t, s.k8s, ing, func() {
		ing.Spec.Rules[0].HTTP.Paths[0].Backend.Service.Port.Number = 8080
	})
	if !s.wait("the changed Ingress is rendered, and reported once more", func() string {
		var cm corev1.ConfigMap
		if reason := get("edge-upstreams", &cm); reason != "" {
			return reason
		}
		switch {
		case !strings.Contains(cm.Data[UpstreamsKey], ":8080"):
			return "the routes are\n" + cm.Data[UpstreamsKey]
		case s.events("Ingress", "shop", "Programmed") < 2:
			return "the event about the Ingress was not repeated"
		}
		return ""
	}) {
		return false
	}

	// The certificate is renewed.
	if reason := get("shop-tls", tls); reason != "" {
		s.t.Fatal(reason)
	}
	tls.Data[corev1.TLSCertKey] = []byte("CRT-RENEWED")
	if err := s.k8s.Update(s.ctx, tls); err != nil {
		s.t.Fatal(err)
	}
	return s.wait("the renewed certificate reaches the proxy", func() string {
		var certs corev1.Secret
		if reason := get("edge-certs", &certs); reason != "" {
			return reason
		}
		if got := string(certs.Data["shop.example.com.crt"]); got != "CRT-RENEWED" {
			return fmt.Sprintf("the proxy's certificate is %q", got)
		}
		return ""
	})
}

// playKubelet runs the pod of every configuration check to the end, with
// exit 0: a test API server has no node, and no Job controller either. The
// pod first cannot pull its image, until the operator has said so on its Job.
func playKubelet(t *testing.T, k8s client.Client, parent context.Context, ns string) {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	t.Cleanup(func() {
		cancel()
		<-done
	})
	// What changes on a Job wakes the controller that owns it.
	touch := func(job *batchv1.Job, value string) {
		base := job.DeepCopy()
		if job.Annotations == nil {
			job.Annotations = map[string]string{}
		}
		job.Annotations["test/kubelet"] = value
		_ = k8s.Patch(ctx, job, client.MergeFrom(base))
	}
	state := func(pod *corev1.Pod, st corev1.ContainerState) error {
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "synapse", State: st}}
		return k8s.Status().Update(ctx, pod)
	}
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			time.Sleep(20 * time.Millisecond)
			var jobs batchv1.JobList
			if err := k8s.List(ctx, &jobs, client.InNamespace(ns), client.MatchingLabels{proxyPartLabel: proxyPartCheck}); err != nil {
				continue
			}
			for i := range jobs.Items {
				job := &jobs.Items[i]
				pod := &corev1.Pod{}
				switch err := k8s.Get(ctx, client.ObjectKey{Namespace: ns, Name: job.Name + "-pod"}, pod); {
				case apierrors.IsNotFound(err):
					pod = &corev1.Pod{
						ObjectMeta: metav1.ObjectMeta{
							Namespace: ns, Name: job.Name + "-pod", Labels: map[string]string{jobNameLabel: job.Name},
							OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(job, batchv1.SchemeGroupVersion.WithKind("Job"))},
						},
						Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "synapse", Image: "example.test/synapse:1.0.0"}}},
					}
					if k8s.Create(ctx, pod) == nil &&
						state(pod, corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}}) == nil {
						touch(job, "pulling")
					}
				case err == nil && job.Annotations[checkPullAnnotation] != "" && job.Annotations["test/kubelet"] == "pulling":
					if state(pod, corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}}) == nil {
						touch(job, "ran")
					}
				}
			}
		}
	}()
}

func (s *proxyStory) playKubelet() { playKubelet(s.t, s.k8s, s.ctx, s.ns) }

func newProxyStory(t *testing.T, admin client.Client, operator *asked) *proxyStory {
	return &proxyStory{
		t: t, ctx: context.Background(), k8s: admin, operator: operator,
		ns: fmt.Sprintf("proxy-rbac-%d", rbacTestRuns.Add(1)),
	}
}

// The role is handed to the ServiceAccount the operator runs as.
func TestProxyRole_IsBoundToTheOperator(t *testing.T) {
	role, binding := loadProxyRole(t)
	var operator corev1.ServiceAccount
	if err := json.Unmarshal(readManifest(t, operatorRoleManifest)["ServiceAccount"], &operator); err != nil {
		t.Fatalf("%s: ServiceAccount: %v", operatorRoleManifest, err)
	}
	if got, want := binding.RoleRef, (rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: role.Name}); got != want {
		t.Errorf("the binding refers to %+v, want %+v", got, want)
	}
	want := []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: operator.Namespace, Name: operator.Name}}
	if !slices.Equal(binding.Subjects, want) {
		t.Errorf("the binding is to %+v, want the operator's ServiceAccount %+v", binding.Subjects, want)
	}
}

// Holding the role and nothing else, the operator is refused nothing; and
// there is nothing it may read that it does not.
func TestProxyRole_IsEnoughToRunAProxy(t *testing.T) {
	role, _ := loadProxyRole(t)
	own, binding := ownCopy(t, role)
	admin := rbacAdmin(t)
	cfg, operator := operatorHolding(t, admin, own, binding)
	stop := runProxyControllers(t, cfg)

	finished := newProxyStory(t, admin, operator).run()
	if err := stop(); err != nil {
		t.Errorf("manager: %v", err)
	}
	if got := operator.refusals(); len(got) > 0 {
		t.Fatalf("the operator was refused:\n  %s", strings.Join(got, "\n  "))
	}
	if !finished {
		t.Fatal("the story stopped early")
	}
	for _, g := range grantsOf(t, role) {
		if needsGatewayAPI(g) && !gatewayAPIServed(t) {
			continue
		}
		if g.verb == readGrant && !operator.didRead(g) {
			t.Errorf("the operator may %s and never did", g)
		}
	}
}

// An operator installed before it served Gateways holds a role that says
// nothing of them, and many clusters come with the Gateway API's kinds. It
// goes on serving its Ingresses, and says what it is missing. A controller
// that may not read a kind it watches never starts, and stops the manager:
// the new version would take the Ingresses down on the day it is rolled out.
func TestProxyRole_WithoutTheGatewayGrantsIngressesAreServed(t *testing.T) {
	if !gatewayAPIServed(t) {
		t.Skip("the API server has no Gateway API")
	}
	ctx := context.Background()
	role, _ := loadProxyRole(t)
	admin := rbacAdmin(t)
	as := func(cfg *rest.Config) client.Client {
		c, err := client.New(cfg, client.Options{Scheme: proxyTestScheme(t)})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}

	ownRole, ownBinding := ownCopy(t, role)
	current, _ := operatorHolding(t, admin, ownRole, ownBinding)
	if err := CheckGatewayAccess(ctx, as(current), ""); err != nil {
		t.Fatalf("with the role as it is: %v", err)
	}

	// Every kind the route controller watches for Gateways is asked about:
	// one it may not read is enough to stop it.
	var older []grant
	asked := 0
	for i, g := range grantsOf(t, role) {
		if !needsGatewayAPI(g) {
			older = append(older, g)
			continue
		}
		if g.verb != readGrant {
			continue
		}
		asked++
		name := fmt.Sprintf("proxy-role-%d", rbacTestRuns.Add(1))
		without, _ := operatorHolding(t, admin, roleOf(name, slices.Delete(grantsOf(t, role), i, i+1)), bindingOf(name))
		if err := CheckGatewayAccess(ctx, as(without), ""); !apierrors.IsForbidden(err) {
			t.Errorf("not allowed to %s: %v, want to be refused", g, err)
		}
	}
	if asked != 5 {
		t.Errorf("%d kinds were asked about, want the five the route controller watches for Gateways", asked)
	}

	// An operator limited to a namespace may hold what is namespaced there
	// and nowhere else. It is asked about that namespace.
	var clusterWide, namespaced []grant
	for _, g := range grantsOf(t, role) {
		if needsGatewayAPI(g) && g.verb == readGrant && g.resource != "gatewayclasses" && g.resource != "namespaces" {
			namespaced = append(namespaced, g)
		} else {
			clusterWide = append(clusterWide, g)
		}
	}
	limited := fmt.Sprintf("proxy-role-%d", rbacTestRuns.Add(1))
	inOne, _ := operatorHolding(t, admin, roleOf(limited, clusterWide), bindingOf(limited))
	for _, obj := range []client.Object{
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: limited}},
		&rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Namespace: limited, Name: limited}, Rules: roleOf(limited, namespaced).Rules},
		&rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Namespace: limited, Name: limited},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: limited},
			Subjects:   bindingOf(limited).Subjects,
		},
	} {
		if err := admin.Create(ctx, obj); err != nil {
			t.Fatalf("create %T: %v", obj, err)
		}
	}
	if err := CheckGatewayAccess(ctx, as(inOne), limited); err != nil {
		t.Errorf("limited to the namespace it may read: %v", err)
	}
	if err := CheckGatewayAccess(ctx, as(inOne), ""); !apierrors.IsForbidden(err) {
		t.Errorf("on the whole cluster, with a role for one namespace: %v, want to be refused", err)
	}
	name := fmt.Sprintf("proxy-role-%d", rbacTestRuns.Add(1))
	cfg, operator := operatorHolding(t, admin, roleOf(name, older), bindingOf(name))
	if err := CheckGatewayAccess(ctx, as(cfg), ""); !apierrors.IsForbidden(err) {
		t.Fatalf("with the role of before: %v, want to be refused", err)
	}

	story := newProxyStory(t, admin, operator)
	story.noGateways = true
	stop := runProxyControllers(t, cfg, story.ns)
	// What it was refused while finding out is how it found out.
	for _, refused := range operator.forget() {
		if !strings.Contains(refused, gwv1.GroupName) && !strings.HasSuffix(refused, "/namespaces") {
			t.Errorf("refused %s, which is not about the Gateway API", refused)
		}
	}
	finished := story.run()
	if err := stop(); err != nil {
		t.Errorf("manager: %v", err)
	}
	if got := operator.refusals(); len(got) > 0 {
		t.Errorf("serving Ingresses, the operator was refused:\n  %s", strings.Join(got, "\n  "))
	}
	if !finished {
		t.Fatal("the story stopped early")
	}
}

// Nothing the role lets the operator change is there for nothing: without
// any one such grant, it is refused something on the way through the same
// story.
//
// Reads are held to this in the test above, by what was asked for. That does
// not work here: a create through server-side apply is a PATCH on the wire,
// and the finalizers grant is checked by the API server on the operator's
// behalf. And withholding does not work there: a manager that cannot read a
// resource it indexes never finishes starting, and cannot be stopped.
func TestProxyRole_GrantsNoWriteItDoesNotUse(t *testing.T) {
	if testing.Short() {
		t.Skip("starts both controllers once for every grant")
	}
	role, _ := loadProxyRole(t)
	admin := rbacAdmin(t)
	grants := grantsOf(t, role)
	for i, without := range grants {
		if without.verb == readGrant || (needsGatewayAPI(without) && !gatewayAPIServed(t)) {
			continue
		}
		t.Run(without.String(), func(t *testing.T) {
			name := fmt.Sprintf("proxy-role-%d", rbacTestRuns.Add(1))
			rest := slices.Delete(slices.Clone(grants), i, i+1)
			cfg, operator := operatorHolding(t, admin, roleOf(name, rest), bindingOf(name), without)
			// On the story's namespace only, so that what is refused is
			// refused for this proxy and not for one another test left.
			story := newProxyStory(t, admin, operator)
			stop := runProxyControllers(t, cfg, story.ns)
			finished := story.run()
			if err := stop(); err != nil {
				t.Errorf("manager: %v", err)
			}
			if finished {
				t.Errorf("the operator did everything it does for a proxy without being allowed to %s", without)
			}
			// With one grant gone, that grant is all it can be refused for.
			// The finalizers one is the exception: it is asked for when an
			// owned object is created, whichever object that is.
			resource, subresource, _ := strings.Cut(without.resource, "/")
			for _, refused := range operator.refusals() {
				t.Log("refused: " + refused)
				switch {
				case !strings.Contains(refused, "/"+story.ns+"/"):
					t.Errorf("refused %s, which is not this story's", refused)
				case subresource == "finalizers":
				case !strings.Contains(refused+"/", "/"+resource+"/") || !strings.HasSuffix(refused, subresource):
					t.Errorf("refused %s, which is not about %s", refused, without)
				}
			}
		})
	}
}

// A role that predates the configuration check has no rule for Jobs. An
// operator that registered a watch on them would not start: its cache of
// Jobs would never fill, and the manager would stop with every controller.
// It looks first, applies configurations unchecked, and says why.
func TestProxyRole_WithoutJobsConfigurationsAreAppliedUnchecked(t *testing.T) {
	role, _ := loadProxyRole(t)
	admin := rbacAdmin(t)
	var older []grant
	for _, g := range grantsOf(t, role) {
		if g.group != "batch" || g.resource != "jobs" {
			older = append(older, g)
		}
	}
	name := fmt.Sprintf("proxy-role-%d", rbacTestRuns.Add(1))
	cfg, operator := operatorHolding(t, admin, roleOf(name, older), bindingOf(name),
		grant{"batch", "jobs", readGrant}, grant{"batch", "jobs", "create"}, grant{"batch", "jobs", "delete"})
	as, err := client.New(cfg, client.Options{Scheme: proxyTestScheme(t)})
	if err != nil {
		t.Fatal(err)
	}
	missing, err := CheckJobAccess(context.Background(), as, "")
	if err != nil {
		t.Fatal(err)
	}
	if missing == "" {
		t.Fatal("an operator with no rule for Jobs is found to have them")
	}

	story := newProxyStory(t, admin, operator)
	stop := runProxyControllersWith(t, cfg, missing, story.ns)
	finished := story.run()
	if err := stop(); err != nil {
		t.Errorf("manager: %v", err)
	}
	if got := operator.refusals(); len(got) > 0 {
		t.Errorf("the operator was refused:\n  %s", strings.Join(got, "\n  "))
	}
	if !finished {
		t.Error("the story stopped early")
	}
	var jobs batchv1.JobList
	if err := admin.List(context.Background(), &jobs, client.InNamespace(story.ns)); err != nil {
		t.Fatal(err)
	}
	if len(jobs.Items) > 0 {
		t.Errorf("%d Jobs were made by an operator that may not make them", len(jobs.Items))
	}
}
