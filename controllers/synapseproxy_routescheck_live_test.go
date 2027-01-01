package controllers

import (
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// setLevel changes the proxy's configuration, which is a new key for the
// check of the routes that are live.
func (e *proxyEnv) setLevel(p *synapsev1alpha1.SynapseProxy, level string) {
	e.t.Helper()
	e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) { s.Logging = &synapsev1alpha1.LoggingSpec{Level: level} })
	e.reconcile(p)
}

// newRoutesJob is the one routes check Job that is not in seen.
func (e *proxyEnv) newRoutesJob(seen ...batchv1.Job) batchv1.Job {
	e.t.Helper()
	var fresh []batchv1.Job
next:
	for _, j := range e.routesJobs() {
		for _, s := range seen {
			if s.Name == j.Name {
				continue next
			}
		}
		fresh = append(fresh, j)
	}
	if len(fresh) != 1 {
		e.t.Fatalf("want one new routes check Job, have %d", len(fresh))
	}
	return fresh[0]
}

// rerun gives the check Job of inputs that were checked before a verdict:
// the Job of that name is made again, and the Pod of its earlier run is gone.
func (e *proxyEnv) rerun(name string, exit int32, message string) {
	e.t.Helper()
	var job batchv1.Job
	if !e.get(name, &job) {
		e.t.Fatalf("no routes check Job %s", name)
	}
	var old corev1.Pod
	if e.get(name+"-pod", &old) {
		if err := e.k8s.Delete(e.ctx, &old); err != nil {
			e.t.Fatal(err)
		}
	}
	e.ran(job, exit, message)
}

// liveRoutes takes a proxy to routes that are live and passed.
func liveRoutes(t *testing.T) (*proxyEnv, *synapsev1alpha1.SynapseProxy, batchv1.Job) {
	t.Helper()
	e := newProxyEnv(t)
	p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckIfPossible))
	e.withRoutesChecker(real)
	e.route(p, "shop.example.com", nil)
	job := e.checkRoutes(p)
	e.ran(job, 0, "")
	e.renderRoutes(p)
	e.reloaded(p)
	if rc := p.Status.RoutesCheck; rc == nil || rc.Result != synapsev1alpha1.ConfigCheckPassed {
		t.Fatalf("the test premise is wrong: status.routesCheck is %+v", rc)
	}
	return e, p, job
}

// refusedLive changes the configuration of liveRoutes and has the check of
// the same routes refuse it. It returns the Jobs seen so far.
func refusedLive(t *testing.T) (*proxyEnv, *synapsev1alpha1.SynapseProxy, []batchv1.Job) {
	t.Helper()
	e, p, first := liveRoutes(t)
	e.setLevel(p, "debug")
	e.renderRoutes(p)
	second := e.newRoutesJob(first)
	e.renderRoutes(p)
	e.ran(second, 1, "error: the certificates do not fit\n")
	e.renderRoutes(p)
	e.reloaded(p)
	return e, p, []batchv1.Job{first, second}
}

func TestRoutesCheck_ARefusalOfTheRoutesInUseIsRecorded(t *testing.T) {
	e, p, _ := refusedLive(t)
	rc := p.Status.RoutesCheck
	if rc == nil || rc.Result != synapsev1alpha1.ConfigCheckFailed || !strings.Contains(rc.Message, "the certificates do not fit") {
		t.Fatalf("status.routesCheck is %+v", rc)
	}
	if !strings.Contains(e.routesFile(p), "shop.example.com") {
		t.Errorf("the routes in use were changed:\n%s", e.routesFile(p))
	}
	e.reconcile(p)
	wantCondition(t, p, ConditionRoutesValid, metav1.ConditionFalse, ReasonCheckConfigFailed)
}

func TestRoutesCheck_ARefusalOfTheRoutesInUseSurvivesAChangeOfInputs(t *testing.T) {
	e, p, seen := refusedLive(t)
	before := p.Status.RoutesCheck.DeepCopy()

	e.setLevel(p, "trace")
	e.renderRoutes(p)
	e.reloaded(p)

	rc := p.Status.RoutesCheck
	if rc == nil || rc.Result != synapsev1alpha1.ConfigCheckFailed {
		t.Fatalf("the refusal of the routes in use went without a check: %+v", rc)
	}
	third := e.newRoutesJob(seen...)
	if third.Name == seen[1].Name {
		t.Fatalf("the routes were not checked again: %s", third.Name)
	}
	e.reconcile(p)
	wantCondition(t, p, ConditionRoutesValid, metav1.ConditionFalse, ReasonCheckConfigFailed)

	// The new check passes: the refusal is replaced by what it found.
	e.renderRoutes(p)
	e.ran(third, 0, "")
	e.renderRoutes(p)
	e.reloaded(p)
	if rc := p.Status.RoutesCheck; rc == nil || rc.Result != synapsev1alpha1.ConfigCheckPassed || rc.Hash == before.Hash {
		t.Errorf("the passed check did not replace the refusal: %+v, was %+v", rc, before)
	}
}

func TestRoutesCheck_ARecheckThatRefusesTheRoutesInUseKeepsRefusing(t *testing.T) {
	e, p, seen := refusedLive(t)
	e.setLevel(p, "trace")
	e.renderRoutes(p)
	third := e.newRoutesJob(seen...)
	e.renderRoutes(p)
	e.ran(third, 1, "error: still refused\n")
	e.renderRoutes(p)
	e.reloaded(p)

	rc := p.Status.RoutesCheck
	if rc == nil || rc.Result != synapsev1alpha1.ConfigCheckFailed || !strings.Contains(rc.Message, "still refused") {
		t.Fatalf("the second refusal is not recorded: %+v", rc)
	}
	// A refusal of the routes in use is again kept through a change.
	e.setLevel(p, "info")
	e.renderRoutes(p)
	e.reloaded(p)
	if rc := p.Status.RoutesCheck; rc == nil || rc.Result != synapsev1alpha1.ConfigCheckFailed {
		t.Errorf("the second refusal went without a check: %+v", rc)
	}
}

// A refusal of a candidate that was held is about routes that never ran. It
// goes when the routes are back: the routes in use are checked, and their
// result takes its place.
func TestRoutesCheck_ARefusalOfAHeldCandidateStillGoesWhenTheRoutesAreBack(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running(routesOptIn(synapsev1alpha1.ConfigCheckIfPossible))
	e.withRoutesChecker(real)
	e.route(p, "bad.example.com", nil)
	job := e.checkRoutes(p)
	e.ran(job, 1, "error: no\n")
	e.renderRoutes(p)
	e.reloaded(p)
	if rc := p.Status.RoutesCheck; rc == nil || rc.Result != synapsev1alpha1.ConfigCheckFailed {
		t.Fatalf("the test premise is wrong: %+v", rc)
	}
	// The candidate is the routes now live, with the key of the refusal gone.
	e.setLevel(p, "debug")
	ing := &networkingv1.Ingress{}
	if err := e.k8s.Get(e.ctx, client.ObjectKey{Namespace: e.ns, Name: "bad-example-com"}, ing); err != nil {
		t.Fatal(err)
	}
	if err := e.k8s.Delete(e.ctx, ing); err != nil {
		t.Fatal(err)
	}
	e.renderRoutes(p)
	live := e.newRoutesJob(job)
	e.renderRoutes(p)
	e.ran(live, 0, "")
	e.renderRoutes(p)
	e.reloaded(p)
	if rc := p.Status.RoutesCheck; rc == nil || rc.Result != synapsev1alpha1.ConfigCheckPassed {
		t.Errorf("the refusal of a held candidate was not replaced by the check of the routes in use: %+v", rc)
	}
}

// A pending check of the routes in use is looked at again, and the routes
// are not held for it.
func TestRoutesCheck_APendingCheckOfTheRoutesInUseIsRequeuedWithoutAHold(t *testing.T) {
	e, p, _ := liveRoutes(t)
	e.setLevel(p, "debug")
	res, err := e.routes.Reconcile(e.ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(p)})
	if err != nil {
		t.Fatal(err)
	}
	if res.RequeueAfter <= 0 {
		t.Errorf("a pending check is not looked at again: %+v", res)
	}
	if !strings.Contains(e.routesFile(p), "shop.example.com") {
		t.Errorf("the routes in use were held back:\n%s", e.routesFile(p))
	}
}

func TestRoutesCheck_APendingOrUnrunCheckKeepsAPassedVerdict(t *testing.T) {
	e, p, first := liveRoutes(t)
	passed := p.Status.RoutesCheck.DeepCopy()

	e.setLevel(p, "debug")
	e.renderRoutes(p) // the check is pending
	e.reloaded(p)
	if rc := p.Status.RoutesCheck; rc == nil || *rc != *passed {
		t.Fatalf("a pending check replaced the verdict: %+v", rc)
	}
	second := e.newRoutesJob(first)
	e.renderRoutes(p)
	e.ran(second, 2, "usage: synapse") // no verdict
	e.renderRoutes(p)
	e.reloaded(p)
	if rc := p.Status.RoutesCheck; rc == nil || *rc != *passed {
		t.Fatalf("a check that gave no verdict replaced the verdict: %+v", rc)
	}
	e.reconcile(p)
	if c := meta.FindStatusCondition(p.Status.Conditions, ConditionRoutesValid); c == nil || c.Status != metav1.ConditionTrue {
		t.Errorf("RoutesValid is %+v", c)
	}
}

func (e *proxyEnv) removeRoute(name string) {
	e.t.Helper()
	ing := &networkingv1.Ingress{}
	if err := e.k8s.Get(e.ctx, client.ObjectKey{Namespace: e.ns, Name: name}, ing); err != nil {
		e.t.Fatal(err)
	}
	if err := e.k8s.Delete(e.ctx, ing); err != nil {
		e.t.Fatal(err)
	}
}

// A refusal of the routes in use is not lost by a change that is checked,
// refused and reverted: the refusal of the candidate took its place, and the
// routes in use are checked again.
func TestRoutesCheck_ARevertedRefusedChangeRechecksTheRoutesInUse(t *testing.T) {
	e, p, seen := refusedLive(t)
	e.route(p, "bad.example.com", nil)
	cand := e.checkRoutes(p)
	e.ran(cand, 1, "error: bad host\n")
	e.renderRoutes(p)
	e.reloaded(p)
	if rc := p.Status.RoutesCheck; rc == nil || rc.Result != synapsev1alpha1.ConfigCheckFailed || !strings.Contains(rc.Message, "bad host") {
		t.Fatalf("the test premise is wrong: %+v", rc)
	}

	e.removeRoute("bad-example-com")
	e.renderRoutes(p)
	e.renderRoutes(p)
	collectGarbage(t, e.k8s, e.ns)
	e.renderRoutes(p)
	e.reloaded(p)
	if rc := p.Status.RoutesCheck; rc == nil || !strings.Contains(rc.Message, "bad host") {
		t.Fatalf("the refusal went before the routes in use were checked: %+v", rc)
	}
	e.rerun(seen[1].Name, 1, "error: the live routes are still refused\n")
	e.renderRoutes(p)
	e.reloaded(p)

	rc := p.Status.RoutesCheck
	if rc == nil || rc.Result != synapsev1alpha1.ConfigCheckFailed || !strings.Contains(rc.Message, "still refused") || !refusesLiveRoutes(rc) {
		t.Fatalf("the refusal of the routes in use was not recorded again: %+v", rc)
	}
	e.reconcile(p)
	wantCondition(t, p, ConditionRoutesValid, metav1.ConditionFalse, ReasonCheckConfigFailed)
}

// The same, with the candidate still pending when it is reverted: the hold
// does not take the refusal of the routes in use away.
func TestRoutesCheck_AHoldDoesNotTakeTheRefusalOfTheRoutesInUseAway(t *testing.T) {
	e, p, _ := refusedLive(t)
	e.route(p, "bad.example.com", nil)
	e.renderRoutes(p)
	e.reloaded(p)
	if rc := p.Status.RoutesCheck; rc == nil || !refusesLiveRoutes(rc) {
		t.Fatalf("a pending candidate replaced the refusal of the routes in use: %+v", rc)
	}

	e.removeRoute("bad-example-com")
	e.renderRoutes(p)
	e.reloaded(p)
	if rc := p.Status.RoutesCheck; rc == nil || !refusesLiveRoutes(rc) {
		t.Fatalf("the revert dropped the refusal without a check: %+v", rc)
	}
}

func (e *proxyEnv) deleteDeployment(p *synapsev1alpha1.SynapseProxy) {
	e.t.Helper()
	if err := e.k8s.Delete(e.ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: p.Name}}); err != nil {
		e.t.Fatal(err)
	}
}

// With no Deployment there is nothing to check the routes against, and the
// refusal of the routes in use is not a result of that: it stays.
func TestRoutesCheck_ARefusalOfTheRoutesInUseSurvivesAMissingDeployment(t *testing.T) {
	e, p, _ := refusedLive(t)
	before := p.Status.RoutesCheck.DeepCopy()

	e.deleteDeployment(p)
	e.renderRoutes(p)
	e.reloaded(p)

	if rc := p.Status.RoutesCheck; rc == nil || *rc != *before {
		t.Fatalf("a missing Deployment took the refusal of the routes in use away: %+v, was %+v", rc, before)
	}
	e.reconcile(p)
	wantCondition(t, p, ConditionRoutesValid, metav1.ConditionFalse, ReasonCheckConfigFailed)
}

// When the Deployment is back with the inputs that were refused, the refusal
// is still the verdict and no new check is started.
func TestRoutesCheck_ARefusalOfTheRoutesInUseIsStillThereWhenTheDeploymentIsBack(t *testing.T) {
	e, p, seen := refusedLive(t)
	before := p.Status.RoutesCheck.DeepCopy()

	e.deleteDeployment(p)
	e.renderRoutes(p)
	e.reconcile(p) // the proxy controller makes the Deployment again
	e.renderRoutes(p)
	e.reloaded(p)

	if rc := p.Status.RoutesCheck; rc == nil || *rc != *before {
		t.Fatalf("the refusal of the routes in use is gone: %+v, was %+v", rc, before)
	}
next:
	for _, j := range e.routesJobs() {
		for _, s := range seen {
			if s.Name == j.Name {
				continue next
			}
		}
		t.Errorf("a new routes check Job was started: %s", j.Name)
	}
	e.reconcile(p)
	wantCondition(t, p, ConditionRoutesValid, metav1.ConditionFalse, ReasonCheckConfigFailed)
}

// When the Deployment is back with other inputs, the routes in use are
// checked again.
func TestRoutesCheck_TheRoutesInUseAreCheckedAgainWhenTheDeploymentIsBackWithOtherInputs(t *testing.T) {
	e, p, seen := refusedLive(t)

	e.deleteDeployment(p)
	e.renderRoutes(p)
	e.setLevel(p, "trace") // also makes the Deployment again
	e.renderRoutes(p)
	e.reloaded(p)

	if rc := p.Status.RoutesCheck; rc == nil || !refusesLiveRoutes(rc) {
		t.Fatalf("the refusal went without a check: %+v", rc)
	}
	if third := e.newRoutesJob(seen...); third.Name == seen[1].Name {
		t.Fatalf("the routes were not checked again: %s", third.Name)
	}
}
