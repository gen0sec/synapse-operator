package controllers

import (
	"slices"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

const userPagesName = "pages"

func withBlockPage(s *synapsev1alpha1.SynapseProxySpec) {
	s.ResponsePages = &synapsev1alpha1.ResponsePagesSpec{
		ConfigMapRef: synapsev1alpha1.ObjectNameReference{Name: userPagesName},
		Block:        &synapsev1alpha1.ResponsePage{HTML: "block.html"},
	}
}

func (e *proxyEnv) setUserPage(html string) {
	e.t.Helper()
	var cm corev1.ConfigMap
	if !e.get(userPagesName, &cm) {
		e.snippetConfigMap(userPagesName, map[string]string{"block.html": html})
		return
	}
	cm.Data = map[string]string{"block.html": html}
	if err := e.k8s.Update(e.ctx, &cm); err != nil {
		e.t.Fatal(err)
	}
}

// acceptedPage is the block page of the accepted copy, and whether there is one.
func (e *proxyEnv) acceptedPage() (string, bool) {
	e.t.Helper()
	var cm corev1.ConfigMap
	if !e.get("edge-response-pages", &cm) {
		return "", false
	}
	return cm.Data["page.global.block.html"], true
}

// newCheckJob is the check Job that is not one of known.
func (e *proxyEnv) newCheckJob(known []batchv1.Job) batchv1.Job {
	e.t.Helper()
	var fresh []batchv1.Job
	for _, j := range e.checkJobs() {
		if !slices.ContainsFunc(known, func(k batchv1.Job) bool { return k.Name == j.Name }) {
			fresh = append(fresh, j)
		}
	}
	if len(fresh) != 1 {
		e.t.Fatalf("want one new check Job, have %d", len(fresh))
	}
	return fresh[0]
}

// checkedPages takes a proxy with pages through a passing check.
func (e *proxyEnv) checkedPages(html string) *synapsev1alpha1.SynapseProxy {
	e.t.Helper()
	e.setUserPage(html)
	p := e.proxy(withBlockPage)
	e.renderRoutes(p)
	e.reconcile(p)
	job := e.onlyCheckJob()
	e.reconcile(p) // the candidate, which the pod needs
	e.ran(job, 0, "")
	e.reconcile(p)
	return p
}

func TestProxy_RefusedTemplateKeepsTheAcceptedSet(t *testing.T) {
	e := newProxyEnv(t)
	e.withChecker(real)
	p := e.checkedPages("<p>one</p>")
	if got, ok := e.acceptedPage(); !ok || got != "<p>one</p>" {
		t.Fatalf("accepted copy is %q, %v after a passed check", got, ok)
	}
	known := e.checkJobs()

	e.setUserPage("<p>two</p>")
	e.reconcile(p)
	job := e.newCheckJob(known)
	e.reconcile(p) // the candidate, which the pod needs
	e.ran(job, 1, "error: response_pages: block: broken template\n")
	e.reconcile(p)

	c := wantCondition(t, p, ConditionConfigValid, metav1.ConditionFalse, ReasonCheckConfigFailed)
	if !strings.Contains(c.Message, "broken template") {
		t.Errorf("message is %q", c.Message)
	}
	if got, _ := e.acceptedPage(); got != "<p>one</p>" {
		t.Errorf("accepted copy is %q, want the set that passed", got)
	}
	e.reconcile(p)
	if got, _ := e.acceptedPage(); got != "<p>one</p>" {
		t.Errorf("accepted copy is %q after another reconcile", got)
	}
}

func TestProxy_CheckSeesThePages(t *testing.T) {
	e := newProxyEnv(t)
	e.withChecker(real)
	e.setUserPage("<p>one</p>")
	p := e.proxy(withBlockPage)
	e.renderRoutes(p)
	e.reconcile(p)

	job := e.onlyCheckJob()
	e.reconcile(p) // the candidate, which the pod needs
	var stub corev1.ConfigMap
	for _, v := range job.Spec.Template.Spec.Volumes {
		if v.Name == "upstreams" {
			if !e.get(v.ConfigMap.Name, &stub) {
				t.Fatalf("no stub ConfigMap %s", v.ConfigMap.Name)
			}
		}
	}
	if stub.Data["page.global.block.html"] != "<p>one</p>" {
		t.Errorf("the stub holds %v", stub.Data)
	}
	if !strings.Contains(stub.Data[UpstreamsKey], "response_pages:") {
		t.Errorf("the stub routes file has no response_pages block:\n%s", stub.Data[UpstreamsKey])
	}
}

func TestProxy_PagesAreHeldWhenTheCheckCannotRun(t *testing.T) {
	e := newProxyEnv(t)
	events := e.withChecker(real)
	e.setUserPage("<p>one</p>")
	p := e.proxy(withBlockPage)
	e.renderRoutes(p)
	e.reconcile(p)
	job := e.onlyCheckJob()
	e.reconcile(p)
	e.ran(job, 2, "usage: synapse")
	e.reconcile(p)

	if st := p.Status.ConfigCheck; st == nil || st.Result != synapsev1alpha1.ConfigCheckNotRun {
		t.Fatalf("status.configCheck is %+v", st)
	}
	if got, ok := e.acceptedPage(); ok {
		t.Errorf("the set was accepted without a check: %q", got)
	}
	e.deployment() // the main config still applies
	if !hasEvent(drain(events), ReasonCheckConfigNotRun) {
		t.Error("no event says the check did not run")
	}

	// A set that was accepted stays, and the edit waits.
	e.reconcile(p)
	if _, ok := e.acceptedPage(); ok {
		t.Error("the set was accepted on a later reconcile")
	}
}

func TestProxy_EditThatCannotBeCheckedKeepsTheAcceptedSet(t *testing.T) {
	e := newProxyEnv(t)
	e.withChecker(real)
	p := e.checkedPages("<p>one</p>")
	known := e.checkJobs()

	e.setUserPage("<p>two</p>")
	e.reconcile(p)
	job := e.newCheckJob(known)
	e.reconcile(p) // the candidate, which the pod needs
	e.ran(job, 2, "usage: synapse")
	e.reconcile(p)

	if got, _ := e.acceptedPage(); got != "<p>one</p>" {
		t.Errorf("accepted copy is %q, want the set that passed", got)
	}
}

func TestProxy_CheckOffAcceptsThePagesUnchecked(t *testing.T) {
	e := newProxyEnv(t)
	e.withChecker(real)
	e.setUserPage("<p>one</p>")
	p := e.proxy(withBlockPage, e.policy(synapsev1alpha1.ConfigCheckOff))
	e.renderRoutes(p)
	e.reconcile(p)

	if n := len(e.checkJobs()); n != 0 {
		t.Errorf("%d check Jobs with the check off", n)
	}
	if got, _ := e.acceptedPage(); got != "<p>one</p>" {
		t.Errorf("accepted copy is %q", got)
	}
}

func TestProxy_WithoutACheckerThePagesAreAccepted(t *testing.T) {
	e := newProxyEnv(t)
	e.setUserPage("<p>one</p>")
	p := e.proxy(withBlockPage)
	e.renderRoutes(p)
	e.reconcile(p)
	if got, _ := e.acceptedPage(); got != "<p>one</p>" {
		t.Errorf("accepted copy is %q", got)
	}
}

func TestProxy_AcceptedCopyBelongsToTheProxy(t *testing.T) {
	e := newProxyEnv(t)
	e.setUserPage("<p>one</p>")
	p := e.proxy(withBlockPage)
	e.renderRoutes(p)
	e.reconcile(p)
	var cm corev1.ConfigMap
	if !e.get("edge-response-pages", &cm) {
		t.Fatal("no accepted copy")
	}
	if !metav1.IsControlledBy(&cm, p) {
		t.Errorf("owner references are %v", cm.OwnerReferences)
	}
}

func TestProxy_UserConfigMapProblemIsReported(t *testing.T) {
	e := newProxyEnv(t)
	p := e.proxy(withBlockPage)
	e.reconcile(p)
	wantCondition(t, p, ConditionConfigValid, metav1.ConditionFalse, ReasonResponsePagesSourceNotFound)
	if _, ok := e.acceptedPage(); ok {
		t.Error("a copy was written for a missing source")
	}
}

func TestProxy_UnsettingThePagesEmptiesTheAcceptedSet(t *testing.T) {
	e := newProxyEnv(t)
	e.withChecker(real)
	p := e.checkedPages("<p>one</p>")

	known := e.checkJobs()
	e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) { s.ResponsePages = nil })
	e.reconcile(p)
	job := e.newCheckJob(known)
	e.reconcile(p) // the candidate, which the pod needs
	e.ran(job, 0, "")
	e.reconcile(p)
	var cm corev1.ConfigMap
	if !e.get("edge-response-pages", &cm) {
		t.Fatal("the accepted copy was deleted")
	}
	if len(cm.Data) != 1 || cm.Data[responsePagesIndexKey] == "" || strings.Contains(cm.Data[responsePagesIndexKey], "block") {
		t.Errorf("the accepted copy holds %v", cm.Data)
	}
}

func TestProxy_NoPagesNoCopy(t *testing.T) {
	e := newProxyEnv(t)
	e.running()
	if _, ok := e.acceptedPage(); ok {
		t.Error("a copy exists for a proxy with no pages")
	}
}

func TestProxy_ResponsePagesDoNotRollThePods(t *testing.T) {
	e := newProxyEnv(t)
	e.withChecker(real)
	p := e.checkedPages("<p>one</p>")
	e.renderRoutes(p)
	e.reconcile(p)
	before := e.deployment()
	known := e.checkJobs()
	var routes corev1.ConfigMap
	e.get(p.Name+"-upstreams", &routes)
	if routes.Data["page.global.block.html"] != "<p>one</p>" {
		t.Fatalf("the routes ConfigMap holds %v", routes.Data)
	}
	upstreams := routes.Data[UpstreamsKey]

	e.setUserPage("<p>two</p>")
	e.reconcile(p)
	job := e.newCheckJob(known)
	e.reconcile(p) // the candidate, which the pod needs
	e.ran(job, 0, "")
	e.reconcile(p)
	e.renderRoutes(p)
	e.reconcile(p)

	e.get(p.Name+"-upstreams", &routes)
	if routes.Data["page.global.block.html"] != "<p>two</p>" {
		t.Fatalf("the template did not reach the routes ConfigMap: %v", routes.Data)
	}
	if routes.Data[UpstreamsKey] != upstreams {
		t.Error("the routes file changed with a template edit")
	}
	after := e.deployment()
	if after.ResourceVersion != before.ResourceVersion {
		t.Error("the Deployment was written for a template edit")
	}
	for _, v := range after.Spec.Template.Spec.Volumes {
		if v.ConfigMap != nil && v.ConfigMap.Name == "edge-response-pages" {
			t.Error("the accepted copy is mounted")
		}
	}
}
