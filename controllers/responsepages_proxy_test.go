package controllers

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kptr "k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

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

// rolledOut has the Deployment report a finished rollout, which envtest has
// no controller to do.
func (e *proxyEnv) rolledOut() {
	e.t.Helper()
	d := e.deployment()
	want := int32(1)
	if d.Spec.Replicas != nil {
		want = *d.Spec.Replicas
	}
	changeStatus(e.t, e.k8s, d, func() {
		d.Status = appsv1.DeploymentStatus{ObservedGeneration: d.Generation, Replicas: want, UpdatedReplicas: want, ReadyReplicas: want, AvailableReplicas: want}
	})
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
	e.rolledOut()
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
	e.rolledOut()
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
	e.rolledOut()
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
	e.rolledOut()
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

func TestProxy_HeldPagesAreCheckedAgainAfterTheRetry(t *testing.T) {
	e := newProxyEnv(t)
	now := real
	e.withChecker(func() time.Time { return now() })
	e.setUserPage("<p>one</p>")
	p := e.proxy(withBlockPage)
	e.renderRoutes(p)
	e.reconcile(p)
	old := e.onlyCheckJob()
	e.reconcile(p) // the candidate, which the pod needs
	e.ran(old, 2, "usage: synapse")
	e.reconcile(p)

	res := e.reconcile(p)
	if e.onlyCheckJob().UID != old.UID {
		t.Fatal("the Job was replaced before the retry")
	}
	if res.RequeueAfter != checkNotRunRetry {
		t.Errorf("requeue after %v, want %v", res.RequeueAfter, checkNotRunRetry)
	}
	if _, ok := e.acceptedPage(); ok {
		t.Fatal("the set was accepted without a check")
	}

	now = func() time.Time { return time.Now().Add(checkNotRunRetry + time.Minute) }
	e.reconcile(p)
	job := e.onlyCheckJob()
	if job.UID == old.UID {
		t.Fatal("the held set was not checked again at the retry")
	}
	if err := e.k8s.Delete(e.ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: old.Name + "-pod"}}); err != nil {
		t.Fatal(err)
	}
	if err := e.k8s.Delete(e.ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: old.Name}}); client.IgnoreNotFound(err) != nil {
		t.Fatal(err)
	}
	now = real
	e.reconcile(p) // the new candidate, which the pod needs
	e.ran(job, 0, "")
	e.reconcile(p)
	e.rolledOut()
	e.reconcile(p)
	if got, ok := e.acceptedPage(); !ok || got != "<p>one</p>" {
		t.Errorf("accepted copy is %q, %v after the retry passed", got, ok)
	}
}

func (e *proxyEnv) foreignAcceptedCopy() {
	e.t.Helper()
	e.create(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: "edge-response-pages"},
		Data:       map[string]string{"theirs": "yes"},
	})
}

func TestProxy_ForeignConfigMapDoesNotBlockAProxyWithoutPages(t *testing.T) {
	e := newProxyEnv(t)
	e.foreignAcceptedCopy()
	p := e.running()

	if c := meta.FindStatusCondition(p.Status.Conditions, ConditionReady); c == nil || c.Reason == ReasonNameCollision {
		t.Errorf("Ready = %+v, the ConfigMap in the way blocks a proxy with no pages", c)
	}
	e.deployment()
	var cm corev1.ConfigMap
	e.get("edge-response-pages", &cm)
	if cm.Data["theirs"] != "yes" || len(cm.OwnerReferences) != 0 || len(cm.Data) != 1 {
		t.Errorf("the ConfigMap in the way was changed: %+v", cm)
	}
}

func TestProxy_ForeignConfigMapIsACollisionForPagesBeforeAnythingIsWritten(t *testing.T) {
	e := newProxyEnv(t)
	e.foreignAcceptedCopy()
	e.setUserPage("<p>one</p>")
	p := e.proxy(withBlockPage)
	e.renderRoutes(p)
	res := e.reconcile(p)

	c := wantCondition(t, p, ConditionReady, metav1.ConditionFalse, ReasonNameCollision)
	if !strings.Contains(c.Message, "ConfigMap") || !strings.Contains(c.Message, `"edge-response-pages"`) {
		t.Errorf("message does not say what is in the way: %s", c.Message)
	}
	if res.RequeueAfter <= 0 {
		t.Error("no retry is scheduled")
	}
	var d appsv1.Deployment
	if e.get("edge", &d) || len(e.configSecrets()) != 0 {
		t.Error("the proxy's objects were written although the accepted copy's name is taken")
	}
	var cm corev1.ConfigMap
	e.get("edge-response-pages", &cm)
	if cm.Data["theirs"] != "yes" || len(cm.OwnerReferences) != 0 {
		t.Errorf("the ConfigMap in the way was changed: %+v", cm)
	}
}

func TestProxy_PagesWaitForTheRolloutOfTheCheckedImage(t *testing.T) {
	e := newProxyEnv(t)
	e.withChecker(real)
	p := e.checkedPages("<p>one</p>")
	known := e.checkJobs()

	e.setUserPage("<p>two</p>")
	e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) { s.Image = "example.test/synapse:2.0.0" })
	e.reconcile(p)
	job := e.newCheckJob(known)
	e.reconcile(p) // the candidate, which the pod needs
	e.ran(job, 0, "")
	res := e.reconcile(p)

	if got := e.deployment().Spec.Template.Spec.Containers[0].Image; got != "example.test/synapse:2.0.0" {
		t.Fatalf("the Deployment runs %s, the checked image was not rolled out", got)
	}
	if got, _ := e.acceptedPage(); got != "<p>one</p>" {
		t.Errorf("accepted copy is %q before the rollout, want the previous set", got)
	}
	if res.RequeueAfter <= 0 {
		t.Error("no retry is scheduled while the rollout runs")
	}

	e.rolledOut()
	e.reconcile(p)
	if got, _ := e.acceptedPage(); got != "<p>two</p>" {
		t.Errorf("accepted copy is %q after the rollout, want the new set", got)
	}
}

// staleDeployments serves the Deployment the way an informer cache does just
// after an apply: the generation and the status of the roll before it.
type staleDeployments struct{ client.Client }

func (c staleDeployments) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := c.Client.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	if d, ok := obj.(*appsv1.Deployment); ok && d.Generation > 1 {
		d.Generation--
		d.Status.ObservedGeneration = d.Generation
	}
	return nil
}

func TestProxy_PagesWaitWhenTheCacheStillShowsTheOldRollout(t *testing.T) {
	e := newProxyEnv(t)
	e.withChecker(real)
	p := e.checkedPages("<p>one</p>")
	known := e.checkJobs()
	e.proxies.Client = staleDeployments{e.k8s}

	e.setUserPage("<p>two</p>")
	e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) { s.Image = "example.test/synapse:2.0.0" })
	e.reconcile(p)
	job := e.newCheckJob(known)
	e.reconcile(p)
	e.ran(job, 0, "")
	e.reconcile(p)

	if got := e.deployment().Spec.Template.Spec.Containers[0].Image; got != "example.test/synapse:2.0.0" {
		t.Fatalf("the Deployment runs %s", got)
	}
	if got, _ := e.acceptedPage(); got != "<p>one</p>" {
		t.Errorf("accepted copy is %q, the cache showed the roll before the image change", got)
	}
}

func TestProxy_PageEditIsAcceptedWhileAReplicaIsStuck(t *testing.T) {
	e := newProxyEnv(t)
	e.withChecker(real)
	p := e.checkedPages("<p>one</p>")
	known := e.checkJobs()
	d := e.deployment()
	changeStatus(t, e.k8s, d, func() {
		d.Status.AvailableReplicas = 0
		d.Status.ReadyReplicas = 0
		d.Status.Conditions = []appsv1.DeploymentCondition{{
			Type: appsv1.DeploymentProgressing, Status: corev1.ConditionFalse, Reason: "ProgressDeadlineExceeded", Message: "stuck",
		}}
	})

	e.setUserPage("<p>two</p>")
	e.reconcile(p)
	job := e.newCheckJob(known)
	e.reconcile(p)
	e.ran(job, 0, "")
	e.reconcile(p)

	if got, _ := e.acceptedPage(); got != "<p>two</p>" {
		t.Errorf("accepted copy is %q, a rollout the edit did not cause held it", got)
	}
}

func TestProxy_RetryOfAHeldSetDoesNotHoldTheProxy(t *testing.T) {
	e := newProxyEnv(t)
	now := real
	e.withChecker(func() time.Time { return now() })
	e.setUserPage("<p>one</p>")
	p := e.proxy(withBlockPage)
	e.renderRoutes(p)
	e.reconcile(p)
	old := e.onlyCheckJob()
	e.reconcile(p)
	e.ran(old, 2, "usage: synapse")
	e.reconcile(p)

	now = func() time.Time { return time.Now().Add(checkNotRunRetry + time.Minute) }
	e.reconcile(p)
	if e.onlyCheckJob().UID == old.UID {
		t.Fatal("the held set was not checked again")
	}
	now = real
	e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) { s.Replicas = kptr.To(int32(3)) })
	e.reconcile(p)

	if r := e.deployment().Spec.Replicas; r == nil || *r != 3 {
		t.Errorf("the Deployment has replicas %v, a retry in flight held the edit", r)
	}
	if c := meta.FindStatusCondition(p.Status.Conditions, ConditionConfigValid); c == nil || c.Status != metav1.ConditionTrue {
		t.Errorf("ConfigValid is %+v while a retry runs", c)
	}
	if _, ok := e.acceptedPage(); ok {
		t.Error("the set was accepted before the retry passed")
	}
}
