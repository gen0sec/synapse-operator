package controllers

import (
	"context"
	"fmt"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

func proxyWithPages() *synapsev1alpha1.SynapseProxy {
	edge := testProxy("synapse-os", "edge")
	edge.Spec.ResponsePages = &synapsev1alpha1.ResponsePagesSpec{
		ConfigMapRef: synapsev1alpha1.ObjectNameReference{Name: "user-pages"},
		Block:        &synapsev1alpha1.ResponsePage{HTML: "block.html", CSP: "default-src 'none'"},
	}
	return edge
}

func blockSet(html string) *responsePageSet {
	return &responsePageSet{
		Pages: []responsePageDef{{Name: "block", HTML: "page.global.block.html", CSP: "default-src 'none'"}},
		Files: map[string][]byte{"page.global.block.html": []byte(html)},
	}
}

// acceptedCopy is the accepted copy of set, as the proxy controller writes it.
func acceptedCopy(proxy *synapsev1alpha1.SynapseProxy, data map[string]string, controlled bool) *corev1.ConfigMap {
	n := proxyResponsePagesName(proxy)
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: n.Namespace, Name: n.Name}, Data: data}
	if controlled {
		cm.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(proxy, synapsev1alpha1.GroupVersion.WithKind("SynapseProxy"))}
	}
	return cm
}

func setAccepted(t *testing.T, r *SynapseRouteReconciler, proxy *synapsev1alpha1.SynapseProxy, data map[string]string) {
	t.Helper()
	var cm corev1.ConfigMap
	if err := r.Get(context.Background(), client.ObjectKeyFromObject(acceptedCopy(proxy, nil, true)), &cm); err != nil {
		t.Fatal(err)
	}
	cm.Data = data
	if err := r.Update(context.Background(), &cm); err != nil {
		t.Fatal(err)
	}
}

func TestRoutes_ResponsePagesComeFromTheAcceptedSet(t *testing.T) {
	edge := proxyWithPages()
	user := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "synapse-os", Name: "user-pages"},
		Data:       map[string]string{"block.html": "<p>the user's, not yet checked</p>"},
	}
	r := newRouteReconciler(t, edge, classFor("public", edge), user,
		acceptedCopy(edge, blockSet("<p>accepted</p>").acceptedData(), true))
	mustReconcileRoutes(t, r, edge)

	cm := routesConfigMap(t, r, edge)
	if got := cm.Data["page.global.block.html"]; got != "<p>accepted</p>" {
		t.Errorf("page.global.block.html = %q, want the accepted copy", got)
	}
	for _, want := range []string{"response_pages:", `dir: "/etc/synapse/upstreams"`, `block: { html: "page.global.block.html" }`, `block: "default-src 'none'"`} {
		if !strings.Contains(cm.Data[UpstreamsKey], want) {
			t.Errorf("routes file lacks %q:\n%s", want, cm.Data[UpstreamsKey])
		}
	}
}

func TestRoutes_ResponsePagesOfAnObjectTheProxyDoesNotControlAreIgnored(t *testing.T) {
	edge := proxyWithPages()
	events := &objEvents{}
	r := newRouteReconciler(t, edge, classFor("public", edge),
		acceptedCopy(edge, blockSet("<p>planted</p>").acceptedData(), false))
	r.Recorder = events
	mustReconcileRoutes(t, r, edge)

	cm := routesConfigMap(t, r, edge)
	if _, ok := cm.Data["page.global.block.html"]; ok || strings.Contains(cm.Data[UpstreamsKey], "response_pages") {
		t.Errorf("pages of a ConfigMap the proxy does not control were served: %v", cm.Data)
	}
	if got := events.reason("ResponsePagesIgnored"); len(got) != 1 {
		t.Errorf("ResponsePagesIgnored events: %v, want one", got)
	}
}

func TestRoutes_ResponsePagesAreIgnoredWhenTheCopyDoesNotHoldTogether(t *testing.T) {
	edge := proxyWithPages()
	data := blockSet("<p>accepted</p>").acceptedData()
	data["page.global.block.html"] = "<p>edited by hand</p>"
	events := &objEvents{}
	r := newRouteReconciler(t, edge, classFor("public", edge), acceptedCopy(edge, data, true))
	r.Recorder = events
	mustReconcileRoutes(t, r, edge)

	if _, ok := routesConfigMap(t, r, edge).Data["page.global.block.html"]; ok {
		t.Error("a copy whose files are not the ones its index hashes was served")
	}
	if got := events.reason("ResponsePagesIgnored"); len(got) != 1 {
		t.Errorf("ResponsePagesIgnored events: %v, want one", got)
	}
}

func TestRoutes_TemplateEditKeepsTheRoutesFile(t *testing.T) {
	edge := proxyWithPages()
	r := newRouteReconciler(t, edge, classFor("public", edge),
		acceptedCopy(edge, blockSet("<p>one</p>").acceptedData(), true))
	mustReconcileRoutes(t, r, edge)
	before := routesConfigMap(t, r, edge)

	setAccepted(t, r, edge, blockSet("<p>two</p>").acceptedData())
	mustReconcileRoutes(t, r, edge)
	after := routesConfigMap(t, r, edge)

	if after.Data[UpstreamsKey] != before.Data[UpstreamsKey] {
		t.Errorf("a template edit changed the routes file:\n%s\n---\n%s", before.Data[UpstreamsKey], after.Data[UpstreamsKey])
	}
	if after.Data["page.global.block.html"] != "<p>two</p>" {
		t.Errorf("the edit did not reach the ConfigMap: %q", after.Data["page.global.block.html"])
	}
}

func TestRoutes_RemovedPagesArePruned(t *testing.T) {
	edge := proxyWithPages()
	r := newRouteReconciler(t, edge, classFor("public", edge),
		acceptedCopy(edge, blockSet("<p>one</p>").acceptedData(), true))
	mustReconcileRoutes(t, r, edge)

	setAccepted(t, r, edge, emptyResponsePagesData())
	mustReconcileRoutes(t, r, edge)
	cm := routesConfigMap(t, r, edge)
	for k := range cm.Data {
		if strings.HasPrefix(k, "page.") {
			t.Errorf("%s stays after the pages were removed", k)
		}
	}
	if strings.Contains(cm.Data[UpstreamsKey], "response_pages") {
		t.Errorf("the routes file still has pages:\n%s", cm.Data[UpstreamsKey])
	}
}

func TestRoutes_ForeignAndCAKeysStay(t *testing.T) {
	edge := proxyWithPages()
	routes := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "synapse-os", Name: "edge-upstreams",
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(edge, synapsev1alpha1.GroupVersion.WithKind("SynapseProxy"))}},
		Data: map[string]string{UpstreamsKey: "old", "notes.txt": "mine"},
	}
	r := newRouteReconciler(t, edge, classFor("public", edge), routes,
		acceptedCopy(edge, blockSet("<p>one</p>").acceptedData(), true))
	mustReconcileRoutes(t, r, edge)
	setAccepted(t, r, edge, emptyResponsePagesData())
	mustReconcileRoutes(t, r, edge)

	cm := routesConfigMap(t, r, edge)
	if cm.Data["notes.txt"] != "mine" {
		t.Errorf("a key of someone else was removed: %v", cm.Data)
	}
}

func TestOlderModes_PageLikeKeyStays(t *testing.T) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "routes"},
		Data:       map[string]string{UpstreamsKey: "old", "page.global.block.html": "not ours"},
	}
	r := &IngressReconciler{
		Client:                newRouteReconciler(t, cm).Client,
		UpstreamsOutConfigMap: client.ObjectKeyFromObject(cm),
	}
	if _, err := r.writeConfigMapIfChanged(context.Background(), "new", nil, nil); err != nil {
		t.Fatal(err)
	}
	var got corev1.ConfigMap
	if err := r.Get(context.Background(), client.ObjectKeyFromObject(cm), &got); err != nil {
		t.Fatal(err)
	}
	if got.Data[UpstreamsKey] != "new" || got.Data["page.global.block.html"] != "not ours" {
		t.Errorf("data is %v", got.Data)
	}
}

func TestRoutes_PagesCountTowardsTheConfigMapLimit(t *testing.T) {
	big := &responsePageSet{
		Pages: []responsePageDef{{Name: "block", HTML: "page.global.block.html", JSON: "page.global.block.json"}},
		Files: map[string][]byte{
			"page.global.block.html": []byte(strings.Repeat("x", 100<<10)),
			"page.global.block.json": []byte(strings.Repeat("x", 100<<10)),
		},
	}
	build := func(withPages bool) (*SynapseRouteReconciler, *synapsev1alpha1.SynapseProxy, error) {
		edge := proxyWithPages()
		objs := append([]client.Object{edge, classFor("public", edge)}, padRoutes(padCount)...)
		if withPages {
			objs = append(objs, acceptedCopy(edge, big.acceptedData(), true))
		}
		r := newRouteReconciler(t, objs...)
		return r, edge, reconcileRoutes(t, r, edge)
	}
	if _, _, err := build(false); err != nil {
		t.Fatalf("the routes alone must fit: %v", err)
	}
	r, edge, err := build(true)
	if err != nil {
		t.Fatalf("the routes must be written without the pages: %v", err)
	}
	cm := routesConfigMap(t, r, edge)
	for k := range cm.Data {
		if strings.HasPrefix(k, pageKeyPrefix) {
			t.Errorf("page key %s was written although the pages do not fit", k)
		}
	}
}

func TestRoutes_PagesAreDroppedBeforeAnyCA(t *testing.T) {
	edge := proxyWithPages()
	objs := append([]client.Object{edge, classFor("public", edge)}, padRoutes(padCount)...)
	bundles := map[string]string{}
	for _, n := range []string{"a", "b"} {
		ca := paddedCA(t, "big-"+n, 60*1024)
		bundles[n] = ca
		objs = append(objs,
			httpsIngress(n, "web", n+".example.com", annPrefix+"upstream-tls-ca", "ca-"+n),
			caSecret(n, "ca-"+n, ca))
	}
	pages := blockSet(strings.Repeat("x", 60<<10))
	objs = append(objs, acceptedCopy(edge, pages.acceptedData(), true))
	events := &objEvents{}
	r := newRouteReconciler(t, objs...)
	r.Recorder = events
	mustReconcileRoutes(t, r, edge)

	cm := routesConfigMap(t, r, edge)
	if _, ok := cm.Data["page.global.block.html"]; ok {
		t.Error("the page was written although the ConfigMap is full")
	}
	if got := caKeys(cm); len(got) != 2 {
		t.Errorf("CA keys are %v, want both kept", got)
	}
	if got := events.reason("ResponsePagesTooLarge"); len(got) != 1 || !strings.HasPrefix(got[0], "synapse-os/edge ") {
		t.Errorf("ResponsePagesTooLarge events: %v, want one on the proxy", got)
	}
	if got := events.reason("UpstreamCAUnusable"); len(got) != 0 {
		t.Errorf("a CA was dropped: %v", got)
	}
}

func TestRoutes_RoutesTooLargeSaysHowBigThePagesAre(t *testing.T) {
	edge := proxyWithPages()
	objs := append([]client.Object{edge, classFor("public", edge)}, padRoutes(1200)...)
	pages := blockSet(strings.Repeat("x", 60<<10))
	objs = append(objs, acceptedCopy(edge, pages.acceptedData(), true))
	err := reconcileRoutes(t, newRouteReconciler(t, objs...), edge)
	if err == nil || !strings.Contains(err.Error(), "RoutesTooLarge") {
		t.Fatalf("reconcile error is %v, want RoutesTooLarge", err)
	}
	if want := fmt.Sprintf("%d bytes of response pages", pages.size()); !strings.Contains(err.Error(), want) {
		t.Errorf("error %q does not say %q", err, want)
	}
}
