package controllers

import (
	"context"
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

// pinnedGlobalOnlyHash is the hash of blockSet("<p>pinned</p>") as it was
// before page sets existed. A set-less proxy keeps it, so its check key and
// its accepted copy do not change when the operator is upgraded.
const pinnedGlobalOnlyHash = "92434fa578780be35f6b08041cee2c522c490221b1c4eb64afc89c1bd5935555"

// setsPages is a global block page and the set "strict": a block page with a
// CSP and a plain-text rate_limited page with none.
func setsPages(strictHTML string) *responsePageSet {
	s := blockSet("<p>global</p>")
	s.Sets = []responsePageSetDef{{Name: "strict", Pages: []responsePageDef{
		{Name: "block", HTML: "page.set.strict.block.html", CSP: "default-src 'self'"},
		{Name: "rate_limited", Text: "page.set.strict.rate_limited.txt", DisableCSP: true},
	}}}
	s.Files["page.set.strict.block.html"] = []byte(strictHTML)
	s.Files["page.set.strict.rate_limited.txt"] = []byte("slow down")
	return s
}

const strictBlock = "    response_pages:\n" +
	"      block: { html: \"page.set.strict.block.html\" }\n" +
	"      rate_limited: { text: \"page.set.strict.rate_limited.txt\" }\n" +
	"      csp:\n" +
	"        block: \"default-src 'self'\"\n" +
	"        rate_limited: false\n"

func TestResponsePageSet_HashIsUnchangedWithoutSets(t *testing.T) {
	if got := blockSet("<p>pinned</p>").Hash(); got != pinnedGlobalOnlyHash {
		t.Errorf("hash = %s, want the one a set-less proxy had before sets", got)
	}
	a, b := setsPages("<p>a</p>"), setsPages("<p>b</p>")
	if a.Hash() == b.Hash() {
		t.Error("the hash ignores the content of a set file")
	}
	c := setsPages("<p>a</p>")
	c.Sets[0].Name = "other"
	if a.Hash() == c.Hash() {
		t.Error("the hash ignores the name of a set")
	}
}

func TestResolveResponsePages_Sets(t *testing.T) {
	spec := &synapsev1alpha1.ResponsePagesSpec{
		ConfigMapRef: synapsev1alpha1.ObjectNameReference{Name: "pages"},
		Block:        &synapsev1alpha1.ResponsePage{HTML: "g"},
		Sets: []synapsev1alpha1.ResponsePageSet{{
			Name:        "strict",
			Block:       &synapsev1alpha1.ResponsePage{HTML: "s", CSP: "default-src 'self'"},
			RateLimited: &synapsev1alpha1.ResponsePage{Text: "t", DisableCSP: true},
		}},
	}
	set, reason, msg, err := resolveResponsePages(context.Background(),
		pagesReader(t, pagesCM(map[string]string{"g": "<p>g</p>", "s": "<p>s</p>", "t": "slow"})), pagesProxy(spec))
	if err != nil || reason != "" {
		t.Fatal(reason, msg, err)
	}
	if string(set.Files["page.set.strict.block.html"]) != "<p>s</p>" || string(set.Files["page.set.strict.rate_limited.txt"]) != "slow" {
		t.Errorf("files = %v", set.Files)
	}
	if len(set.Sets) != 1 || set.Sets[0].Name != "strict" || len(set.Sets[0].Pages) != 2 ||
		set.Sets[0].Pages[0].HTML != "page.set.strict.block.html" || !set.Sets[0].Pages[1].DisableCSP {
		t.Errorf("sets = %+v", set.Sets)
	}
	if set.Hash() == (&responsePageSet{Pages: set.Pages, Files: set.Files}).Hash() {
		t.Error("the hash does not cover the sets")
	}

	spec.Sets[0].Block.HTML = "missing"
	_, reason, msg, _ = resolveResponsePages(context.Background(),
		pagesReader(t, pagesCM(map[string]string{"g": "x", "s": "x", "t": "x"})), pagesProxy(spec))
	if reason != ReasonResponsePagesKeyNotFound || !strings.Contains(msg, "spec.responsePages.sets[strict].block") || !strings.Contains(msg, `"missing"`) {
		t.Errorf("missing key: %q %q", reason, msg)
	}
	spec.Sets[0].Block.HTML = "s"

	big := strings.Repeat("x", 200<<10)
	_, reason, msg, _ = resolveResponsePages(context.Background(),
		pagesReader(t, pagesCM(map[string]string{"g": big, "s": big, "t": "x"})), pagesProxy(spec))
	if reason != ReasonResponsePagesTooLarge || !strings.Contains(msg, "together") {
		t.Errorf("the files of the sets count towards the total: %q %q", reason, msg)
	}

	spec.Sets[0].Block.HTML = "bin"
	_, reason, msg, _ = resolveResponsePages(context.Background(), pagesReader(t, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "pages", Namespace: "synapse-os"},
		Data:       map[string]string{"g": "x", "t": "x"}, BinaryData: map[string][]byte{"bin": {0xff}}}), pagesProxy(spec))
	if reason != ReasonResponsePagesInvalid || !strings.Contains(msg, "sets[strict].block") {
		t.Errorf("not UTF-8: %q %q", reason, msg)
	}
}

func TestAcceptedResponsePages_Sets(t *testing.T) {
	set := setsPages("<p>s</p>")
	data := set.acceptedData()
	got, err := parseAcceptedResponsePages(&corev1.ConfigMap{Data: data})
	if err != nil || got == nil || got.Hash() != set.Hash() || got.set("strict") == nil || got.set("nope") != nil {
		t.Fatalf("round trip: %+v %v", got, err)
	}
	if string(got.Files["page.set.strict.rate_limited.txt"]) != "slow down" {
		t.Errorf("files = %v", got.Files)
	}
	tampered := map[string]string{}
	for k, v := range data {
		tampered[k] = v
	}
	tampered["page.set.strict.block.html"] = "<script>"
	if _, err := parseAcceptedResponsePages(&corev1.ConfigMap{Data: tampered}); err == nil {
		t.Error("a set file that is not the one the index hashes was accepted")
	}
	delete(tampered, "page.set.strict.block.html")
	if _, err := parseAcceptedResponsePages(&corev1.ConfigMap{Data: tampered}); err == nil {
		t.Error("an index that names a missing set file was accepted")
	}

	only := &responsePageSet{
		Sets:  setsPages("<p>s</p>").Sets,
		Files: map[string][]byte{"page.set.strict.block.html": []byte("s"), "page.set.strict.rate_limited.txt": []byte("t")},
	}
	got, err = parseAcceptedResponsePages(&corev1.ConfigMap{Data: only.acceptedData()})
	if err != nil || got == nil || got.set("strict") == nil {
		t.Errorf("a copy with sets and no global page is a set: %+v %v", got, err)
	}
}

// setsReconciler renders into a ConfigMap, with the global pages and the
// sets of set, for Ingresses and HTTPRoutes alike.
func setsReconciler(t *testing.T, events record.EventRecorder, set *responsePageSet, ownership bool, objs ...client.Object) *IngressReconciler {
	t.Helper()
	gc := &gwv1.GatewayClass{}
	gc.Name = "synapse"
	gc.Spec.ControllerName = gwv1.GatewayController(ControllerName)
	gw := &gwv1.Gateway{}
	gw.Name, gw.Namespace = "gw", "default"
	gw.Spec.GatewayClassName = "synapse"
	r := &IngressReconciler{
		Client: fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(append([]client.Object{gc, gw}, objs...)...).
			WithStatusSubresource(&gwv1.GatewayClass{}, &gwv1.Gateway{}, &gwv1.HTTPRoute{}).Build(),
		IngressClassName: "synapse", CertsOutDir: t.TempDir(),
		UpstreamsOutConfigMap: types.NamespacedName{Namespace: "synapse-os", Name: "routes"},
		ClusterDomain:         "cluster.local", GatewayAPI: true, Recorder: events,
		ResponsePages: set,
		EventsOn:      routedIngress("proxy", nil, ""),
	}
	if ownership {
		r.HostOwnership = true
		r.HostClaims = types.NamespacedName{Namespace: "default", Name: "claims"}
	}
	return r
}

func setsRender(t *testing.T, r *IngressReconciler) map[string]string {
	t.Helper()
	if _, _, _, err := r.render(context.Background()); err != nil {
		t.Fatal(err)
	}
	var cm corev1.ConfigMap
	if err := r.Get(context.Background(), r.UpstreamsOutConfigMap, &cm); err != nil {
		t.Fatal(err)
	}
	return cm.Data
}

const pageSetKey = "response-pages"

func TestRender_ResponsePageSets(t *testing.T) {
	for _, tc := range []struct {
		name string
		mk   func(ns, name, host string, kv ...string) client.Object
	}{
		{"Ingress", func(ns, name, host string, kv ...string) client.Object {
			return annotated(ingressIn(ns, name, host, "/"), kv...)
		}},
		{"HTTPRoute", func(ns, name, host string, kv ...string) client.Object {
			return hstsRoute(ns, name, host, "/", kv...)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			events := &objEvents{}
			r := setsReconciler(t, events, setsPages("<p>s</p>"), false,
				tc.mk("a", "shop", "shop.example.com", pageSetKey, "strict"),
				tc.mk("a", "plain", "plain.example.com"),
				tc.mk("a", "ghost", "ghost.example.com", pageSetKey, "nope"))
			data := setsRender(t, r)
			out := data[UpstreamsKey]

			if !strings.Contains(hostBlock(t, out, "shop.example.com"), "    tls:\n      terminate: {}\n"+strictBlock+"    paths:\n") {
				t.Errorf("the host that chose the set lacks its pages:\n%s", out)
			}
			if strings.Contains(hostBlock(t, out, "plain.example.com"), "response_pages") {
				t.Errorf("a host that chose nothing has a block:\n%s", out)
			}
			if strings.Contains(hostBlock(t, out, "ghost.example.com"), "response_pages") {
				t.Errorf("a host that chose an unknown set has a block:\n%s", out)
			}
			if strings.Count(out, "response_pages:") != 2 {
				t.Errorf("want the global block and one host block:\n%s", out)
			}
			for k, v := range map[string]string{"page.global.block.html": "<p>global</p>", "page.set.strict.block.html": "<p>s</p>", "page.set.strict.rate_limited.txt": "slow down"} {
				if data[k] != v {
					t.Errorf("%s = %q, want %q", k, data[k], v)
				}
			}
			unknown := events.reason("ResponsePageSetUnknown")
			if len(unknown) != 1 || !strings.Contains(unknown[0], "a/ghost") || !strings.Contains(unknown[0], `"nope"`) {
				t.Errorf("ResponsePageSetUnknown events: %v", unknown)
			}
			if got := events.reason("ResponsePageSetNotOwner"); len(got) != 0 {
				t.Errorf("unexpected %v", got)
			}
		})
	}
}

func TestRender_ResponsePageSetsWithoutUseWriteNothingNew(t *testing.T) {
	with := setsPages("<p>s</p>")
	without := blockSet("<p>global</p>")
	objs := func() []client.Object {
		return []client.Object{annotated(ingressIn("a", "shop", "shop.example.com", "/"))}
	}
	a := setsRender(t, setsReconciler(t, &objEvents{}, with, false, objs()...))
	b := setsRender(t, setsReconciler(t, &objEvents{}, without, false, objs()...))
	if a[UpstreamsKey] != b[UpstreamsKey] {
		t.Errorf("sets nobody chose changed the routes file:\n%s\n---\n%s", a[UpstreamsKey], b[UpstreamsKey])
	}
}

func TestRender_ResponsePageSetOnlyTheOwnerChooses(t *testing.T) {
	for _, ownership := range []bool{false, true} {
		t.Run(map[bool]string{false: "first", true: "ownership"}[ownership], func(t *testing.T) {
			events := &objEvents{}
			r := setsReconciler(t, events, setsPages("<p>s</p>"), ownership,
				ingressIn("a", "shop", "shop.example.com", "/"),
				hstsRoute("b", "intruder", "shop.example.com", "/other", pageSetKey, "strict"))
			out := setsRender(t, r)[UpstreamsKey]
			if strings.Contains(hostBlock(t, out, "shop.example.com"), "response_pages") {
				t.Errorf("a namespace that does not own the host chose its pages:\n%s", out)
			}
			got := events.reason("ResponsePageSetNotOwner")
			if len(got) != 1 || !strings.Contains(got[0], "b/intruder") || !strings.Contains(got[0], "namespace a") {
				t.Errorf("ResponsePageSetNotOwner events: %v", got)
			}
			if !strings.Contains(out, "\nresponse_pages:\n") {
				t.Errorf("the global pages are gone:\n%s", out)
			}
		})
	}
}

func TestRender_ResponsePageSetDelegationDoesNotApply(t *testing.T) {
	// The host belongs to the namespace of the Gateway, so the route of b is
	// delegated its hsts annotations. Its page set is not delegated.
	events := &objEvents{}
	r := setsReconciler(t, events, setsPages("<p>s</p>"), false,
		ingressIn("default", "shop", "shop.example.com", "/"),
		hstsRoute("b", "intruder", "shop.example.com", "/other", pageSetKey, "strict", "hsts-max-age", "600"))
	r.GatewayHSTSDelegation = true
	out := setsRender(t, r)[UpstreamsKey]
	block := hostBlock(t, out, "shop.example.com")
	if !strings.Contains(block, "600") {
		t.Fatalf("control: delegation did not apply to the hsts of the route:\n%s", out)
	}
	if strings.Contains(block, "response_pages") {
		t.Errorf("hsts delegation let a route choose the pages:\n%s", out)
	}
	if got := events.reason("ResponsePageSetNotOwner"); len(got) != 1 {
		t.Errorf("ResponsePageSetNotOwner events: %v", got)
	}
}

func TestRender_ResponsePageSetConflict(t *testing.T) {
	set := setsPages("<p>s</p>")
	set.Sets = append(set.Sets, responsePageSetDef{Name: "calm", Pages: []responsePageDef{{Name: "block", HTML: "page.set.calm.block.html"}}})
	set.Files["page.set.calm.block.html"] = []byte("calm")
	for _, tc := range []struct {
		name string
		objs []client.Object
	}{
		{"Ingress", []client.Object{
			annotated(ingressIn("a", "one", "shop.example.com", "/"), pageSetKey, "strict"),
			annotated(ingressIn("a", "two", "shop.example.com", "/two"), pageSetKey, "calm")}},
		{"HTTPRoute", []client.Object{
			hstsRoute("a", "one", "shop.example.com", "/", pageSetKey, "strict"),
			hstsRoute("a", "two", "shop.example.com", "/two", pageSetKey, "calm")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			events := &objEvents{}
			out := setsRender(t, setsReconciler(t, events, set, false, tc.objs...))[UpstreamsKey]
			if !strings.Contains(hostBlock(t, out, "shop.example.com"), strictBlock) || strings.Contains(out, "page.set.calm") {
				t.Errorf("the first set does not keep the host:\n%s", out)
			}
			got := events.reason("HostSettingConflict")
			if len(got) != 1 || !strings.Contains(got[0], "a/two") || !strings.Contains(got[0], "response page sets") {
				t.Errorf("HostSettingConflict events: %v", got)
			}
		})
	}
	same := []client.Object{
		annotated(ingressIn("a", "one", "shop.example.com", "/"), pageSetKey, "strict"),
		annotated(ingressIn("a", "two", "shop.example.com", "/two"), pageSetKey, " strict "),
	}
	events := &objEvents{}
	out := setsRender(t, setsReconciler(t, events, set, false, same...))[UpstreamsKey]
	if !strings.Contains(hostBlock(t, out, "shop.example.com"), strictBlock) || len(events.reason("HostSettingConflict")) != 0 {
		t.Errorf("the same set twice is no conflict:\n%s\n%v", out, events.got)
	}
}

func TestRender_ResponsePageSetNeverOnPassthrough(t *testing.T) {
	r := setsReconciler(t, &objEvents{}, setsPages("<p>s</p>"), false,
		annotated(ingressIn("a", "pass", "pass.example.com", "/"), "ssl-passthrough", "true", pageSetKey, "strict"))
	out := setsRender(t, r)[UpstreamsKey]
	if strings.Contains(hostBlock(t, out, "pass.example.com"), "response_pages") {
		t.Errorf("a passthrough host got pages:\n%s", out)
	}
}

func TestRender_ResponsePageSetWithoutPagesIsUnknown(t *testing.T) {
	events := &objEvents{}
	r := setsReconciler(t, events, nil, false,
		annotated(ingressIn("a", "shop", "shop.example.com", "/"), pageSetKey, "strict"))
	out := setsRender(t, r)[UpstreamsKey]
	if strings.Contains(out, "response_pages") {
		t.Errorf("pages without a proxy that has them:\n%s", out)
	}
	if got := events.reason("ResponsePageSetUnknown"); len(got) != 1 {
		t.Errorf("ResponsePageSetUnknown events: %v", got)
	}
}

func TestRoutes_ResponsePageSetEditKeepsTheRoutesFile(t *testing.T) {
	edge := proxyWithPages()
	shop := annotated(ingressIn("a", "shop", "shop.example.com", "/"), pageSetKey, "strict")
	shop.Spec.IngressClassName = ptr("public")
	r := newRouteReconciler(t, edge, classFor("public", edge), shop,
		acceptedCopy(edge, setsPages("<p>one</p>").acceptedData(), true))
	mustReconcileRoutes(t, r, edge)
	before := routesConfigMap(t, r, edge)
	if !strings.Contains(before.Data[UpstreamsKey], strictBlock) {
		t.Fatalf("the host lacks its set:\n%s", before.Data[UpstreamsKey])
	}

	setAccepted(t, r, edge, setsPages("<p>two</p>").acceptedData())
	mustReconcileRoutes(t, r, edge)
	after := routesConfigMap(t, r, edge)
	if after.Data[UpstreamsKey] != before.Data[UpstreamsKey] {
		t.Errorf("a set template edit changed the routes file:\n%s\n---\n%s", before.Data[UpstreamsKey], after.Data[UpstreamsKey])
	}
	if after.Data["page.set.strict.block.html"] != "<p>two</p>" {
		t.Errorf("the edit did not reach the ConfigMap: %q", after.Data["page.set.strict.block.html"])
	}
}

func TestRoutes_RemovedResponsePageSetIsPruned(t *testing.T) {
	edge := proxyWithPages()
	shop := annotated(ingressIn("a", "shop", "shop.example.com", "/"), pageSetKey, "strict")
	shop.Spec.IngressClassName = ptr("public")
	events := &objEvents{}
	r := newRouteReconciler(t, edge, classFor("public", edge), shop,
		acceptedCopy(edge, setsPages("<p>one</p>").acceptedData(), true))
	r.Recorder = events
	mustReconcileRoutes(t, r, edge)

	setAccepted(t, r, edge, blockSet("<p>global</p>").acceptedData())
	mustReconcileRoutes(t, r, edge)
	cm := routesConfigMap(t, r, edge)
	for k := range cm.Data {
		if strings.HasPrefix(k, "page.set.") {
			t.Errorf("%s stays after the set was removed", k)
		}
	}
	if strings.Contains(hostBlock(t, cm.Data[UpstreamsKey], "shop.example.com"), "response_pages") {
		t.Errorf("the host still names the removed set:\n%s", cm.Data[UpstreamsKey])
	}
	if got := events.reason("ResponsePageSetUnknown"); len(got) == 0 {
		t.Error("the host that names the removed set was not told")
	}
}

func TestRoutes_SetsCountTowardsTheConfigMapLimit(t *testing.T) {
	big := setsPages("<p>s</p>")
	big.Files["page.set.strict.block.html"] = []byte(strings.Repeat("x", 200<<10))
	edge := proxyWithPages()
	shop := annotated(ingressIn("a", "shop", "shop.example.com", "/"), pageSetKey, "strict")
	shop.Spec.IngressClassName = ptr("public")
	objs := append([]client.Object{edge, classFor("public", edge), shop, acceptedCopy(edge, big.acceptedData(), true)}, padRoutes(padCount)...)
	r := newRouteReconciler(t, objs...)
	mustReconcileRoutes(t, r, edge)
	cm := routesConfigMap(t, r, edge)
	for k := range cm.Data {
		if strings.HasPrefix(k, pageKeyPrefix) {
			t.Errorf("page key %s was written although the sets do not fit", k)
		}
	}
	if strings.Contains(cm.Data[UpstreamsKey], "response_pages") {
		t.Errorf("a host names pages that were dropped:\n%s", cm.Data[UpstreamsKey])
	}
}

func withSet(s *synapsev1alpha1.SynapseProxySpec) {
	s.ResponsePages = &synapsev1alpha1.ResponsePagesSpec{
		ConfigMapRef: synapsev1alpha1.ObjectNameReference{Name: userPagesName},
		Block:        &synapsev1alpha1.ResponsePage{HTML: "block.html"},
		Sets:         []synapsev1alpha1.ResponsePageSet{{Name: "strict", Block: &synapsev1alpha1.ResponsePage{HTML: "strict.html"}}},
	}
}

func (e *proxyEnv) setUserPages(data map[string]string) {
	e.t.Helper()
	var cm corev1.ConfigMap
	if !e.get(userPagesName, &cm) {
		e.snippetConfigMap(userPagesName, data)
		return
	}
	cm.Data = data
	if err := e.k8s.Update(e.ctx, &cm); err != nil {
		e.t.Fatal(err)
	}
}

func TestProxy_CheckStubReferencesEverySet(t *testing.T) {
	e := newProxyEnv(t)
	e.withChecker(real)
	e.setUserPages(map[string]string{"block.html": "<p>g</p>", "strict.html": "<p>s</p>"})
	p := e.proxy(withSet)
	e.renderRoutes(p)
	e.reconcile(p)
	job := e.onlyCheckJob()
	e.reconcile(p)
	var stub corev1.ConfigMap
	for _, v := range job.Spec.Template.Spec.Volumes {
		if v.Name == "upstreams" && !e.get(v.ConfigMap.Name, &stub) {
			t.Fatalf("no stub ConfigMap %s", v.ConfigMap.Name)
		}
	}
	if stub.Data["page.set.strict.block.html"] != "<p>s</p>" {
		t.Errorf("the stub holds %v", stub.Data)
	}
	if !strings.Contains(stub.Data[UpstreamsKey], "\"strict.check.invalid\"") ||
		!strings.Contains(stub.Data[UpstreamsKey], "      block: { html: \"page.set.strict.block.html\" }") {
		t.Errorf("the stub routes file does not reference the set:\n%s", stub.Data[UpstreamsKey])
	}
}

func TestProxy_CheckKeyCoversTheSets(t *testing.T) {
	p := testProxy("synapse-os", "edge")
	a := proxyCheckInput(p, "s", "h", "k", "", setsPages("<p>a</p>"))
	b := proxyCheckInput(p, "s", "h", "k", "", setsPages("<p>b</p>"))
	if a.ConfigHash == b.ConfigHash {
		t.Error("a set edit does not change the check key")
	}
}

func TestProxy_RefusedSetTemplateKeepsTheAcceptedSet(t *testing.T) {
	e := newProxyEnv(t)
	e.withChecker(real)
	data := func(s string) map[string]string { return map[string]string{"block.html": "<p>g</p>", "strict.html": s} }
	e.setUserPages(data("<p>one</p>"))
	p := e.proxy(withSet)
	e.renderRoutes(p)
	e.reconcile(p)
	job := e.onlyCheckJob()
	e.reconcile(p)
	e.ran(job, 0, "")
	e.reconcile(p)
	e.rolledOut()
	e.reconcile(p)
	accepted := func() string {
		var cm corev1.ConfigMap
		if !e.get("edge-response-pages", &cm) {
			return ""
		}
		return cm.Data["page.set.strict.block.html"]
	}
	if got := accepted(); got != "<p>one</p>" {
		t.Fatalf("accepted set page is %q after a passed check", got)
	}
	known := e.checkJobs()

	e.setUserPages(data("<p>two</p>"))
	e.reconcile(p)
	job = e.newCheckJob(known)
	e.reconcile(p)
	e.ran(job, 1, "error: response_pages: strict: broken template\n")
	e.reconcile(p)
	wantCondition(t, p, ConditionConfigValid, metav1.ConditionFalse, ReasonCheckConfigFailed)
	if got := accepted(); got != "<p>one</p>" {
		t.Errorf("accepted set page is %q, want the one that passed", got)
	}
}
