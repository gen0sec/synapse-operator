package controllers

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// There is no Job controller and no kubelet behind the test API server: the
// tests play them, by creating the pod a Job would have started.

// withChecker makes the proxy controller check configurations as it does in
// the operator, and returns what it says in events.
func (e *proxyEnv) withChecker(now func() time.Time) *record.FakeRecorder {
	e.t.Helper()
	events := record.NewFakeRecorder(50)
	e.proxies.Recorder = events
	e.proxies.Checker = &jobChecker{Client: e.k8s, Reader: e.k8s, Now: now}
	return events
}

func (e *proxyEnv) checkJobs() []batchv1.Job {
	e.t.Helper()
	var list batchv1.JobList
	if err := e.k8s.List(e.ctx, &list, client.InNamespace(e.ns), client.MatchingLabels{proxyPartLabel: proxyPartCheck}); err != nil {
		e.t.Fatal(err)
	}
	return list.Items
}

func (e *proxyEnv) onlyCheckJob() batchv1.Job {
	e.t.Helper()
	jobs := e.checkJobs()
	if len(jobs) != 1 {
		e.t.Fatalf("want one check Job, have %d", len(jobs))
	}
	return jobs[0]
}

// ran is a pod of the Job whose container has ended.
func (e *proxyEnv) ran(job batchv1.Job, exit int32, message string) {
	e.t.Helper()
	e.pod(job, corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: exit, Message: message}})
}

func (e *proxyEnv) stuck(job batchv1.Job, reason string) {
	e.t.Helper()
	e.pod(job, corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason}})
}

func (e *proxyEnv) pod(job batchv1.Job, state corev1.ContainerState) {
	e.t.Helper()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: e.ns, Name: job.Name + "-pod", Labels: map[string]string{jobNameLabel: job.Name},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(&job, batchv1.SchemeGroupVersion.WithKind("Job"))},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "synapse", Image: "example.test/synapse:1.0.0"}}},
	}
	e.create(pod)
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "synapse", State: state}}
	if err := e.k8s.Status().Update(e.ctx, pod); err != nil {
		e.t.Fatal(err)
	}
}

func (e *proxyEnv) debug(p *synapsev1alpha1.SynapseProxy, level string) {
	e.t.Helper()
	e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) { s.Logging = &synapsev1alpha1.LoggingSpec{Level: level} })
}

func (e *proxyEnv) policy(policy synapsev1alpha1.ConfigCheckPolicy) func(*synapsev1alpha1.SynapseProxySpec) {
	return func(s *synapsev1alpha1.SynapseProxySpec) {
		s.ConfigCheck = &synapsev1alpha1.ConfigCheckSpec{Policy: policy}
	}
}

func drain(events *record.FakeRecorder) []string {
	var out []string
	for {
		select {
		case ev := <-events.Events:
			out = append(out, ev)
		default:
			return out
		}
	}
}

func hasEvent(events []string, want string) bool {
	for _, ev := range events {
		if strings.Contains(ev, want) {
			return true
		}
	}
	return false
}

func real() time.Time { return time.Now() }

// recordingChecker passes every check and keeps what it was asked.
type recordingChecker struct{ inputs []checkInput }

func (c *recordingChecker) Check(_ context.Context, in checkInput) (checkResult, error) {
	c.inputs = append(c.inputs, in)
	return checkResult{State: checkPassed}, nil
}

// A Generation would check a refused config again on every spec change. The
// pins cannot see it: it would be set after proxyCheckInput returns.
func TestProxy_CheckWithoutUserVolumesHasNoGeneration(t *testing.T) {
	e := newProxyEnv(t)
	checker := &recordingChecker{}
	e.proxies.Checker = checker
	p := e.running()

	if p.Generation == 0 || len(checker.inputs) == 0 {
		t.Fatalf("setup: generation %d, %d checks", p.Generation, len(checker.inputs))
	}
	for _, in := range checker.inputs {
		if in.Generation != 0 {
			t.Errorf("checked with Generation %d, want 0", in.Generation)
		}
	}
}

func TestProxy_RefusedCheckLeavesTheRunningProxyAlone(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running()
	before := e.deployment().ResourceVersion
	running, hash := e.configSecretName(), p.Status.ConfigHash
	e.withChecker(real)

	e.debug(p, "debug")
	e.reconcile(p)
	job := e.onlyCheckJob()
	e.reconcile(p) // the candidate, which the pod needs
	e.ran(job, 1, "warning: security_rules.yaml missing\nerror: routes: unknown field\n")
	e.reconcile(p)

	c := wantCondition(t, p, ConditionConfigValid, metav1.ConditionFalse, ReasonCheckConfigFailed)
	if !strings.Contains(c.Message, "error: routes: unknown field") || strings.Contains(c.Message, "warning:") {
		t.Errorf("message is %q", c.Message)
	}
	wantCondition(t, p, ConditionReady, metav1.ConditionFalse, ReasonConfigInvalid)
	if e.deployment().ResourceVersion != before || e.configSecretName() != running {
		t.Error("the Deployment was written although Synapse refused the config")
	}
	if p.Status.ConfigHash != hash {
		t.Errorf("configHash moved to %q", p.Status.ConfigHash)
	}
	if got := e.configSecrets(); len(got) != 2 {
		t.Errorf("config Secrets are %v: nothing may be pruned on a refusal, and the candidate is what the check read", got)
	}
	if st := p.Status.ConfigCheck; st == nil || st.Result != synapsev1alpha1.ConfigCheckFailed {
		t.Errorf("status.configCheck is %+v", st)
	}

	// The Job is gone and the verdict stands: no second run of the same check.
	if err := e.k8s.Delete(e.ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
		t.Fatal(err)
	}
	e.reconcile(p)
	if len(e.checkJobs()) != 0 {
		t.Error("a refused configuration was checked again")
	}
	c = wantCondition(t, p, ConditionConfigValid, metav1.ConditionFalse, ReasonCheckConfigFailed)
	if !strings.Contains(c.Message, "error: routes: unknown field") {
		t.Errorf("the refusal's message was lost: %q", c.Message)
	}
	if e.deployment().ResourceVersion != before {
		t.Error("the Deployment was written on a later reconcile")
	}
}

func TestProxy_PassedCheckRollsThePods(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running()
	first := e.configSecretName()
	e.withChecker(real)

	e.debug(p, "debug")
	e.reconcile(p)
	e.reconcile(p) // the candidate, which the pod needs
	e.ran(e.onlyCheckJob(), 0, "")
	e.reconcile(p)

	if e.configSecretName() == first {
		t.Fatal("the pod template still mounts the old config Secret")
	}
	wantCondition(t, p, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
	if st := p.Status.ConfigCheck; st == nil || st.Result != synapsev1alpha1.ConfigCheckPassed {
		t.Errorf("status.configCheck is %+v", st)
	}
	if got := e.configSecrets(); len(got) != 1 {
		t.Errorf("config Secrets are %v, want only the new one", got)
	}
}

func TestProxy_PendingCheckAppliesNothing(t *testing.T) {
	e := newProxyEnv(t)
	e.withChecker(real)
	p := e.proxy()
	e.renderRoutes(p)

	res := e.reconcile(p)
	var d appsv1.Deployment
	if e.get("edge", &d) {
		t.Fatal("a Deployment was created before the check had a verdict")
	}
	if res.RequeueAfter != 10*time.Second {
		t.Errorf("requeue after %v, want 10s", res.RequeueAfter)
	}
	wantCondition(t, p, ConditionConfigValid, metav1.ConditionUnknown, ReasonCheckPending)
	wantCondition(t, p, ConditionReady, metav1.ConditionFalse, ReasonCheckPending)
	if len(e.configSecrets()) != 1 {
		t.Error("the check has no config to read: the candidate Secret is written first")
	}
	job := e.onlyCheckJob()
	e.reconcile(p)
	if got := e.onlyCheckJob(); got.Name != job.Name || got.UID != job.UID {
		t.Error("a second reconcile replaced the Job")
	}

	e.ran(job, 0, "")
	e.reconcile(p)
	e.deployment()
}

func TestProxy_CheckIsNotRepeatedForTheSameKey(t *testing.T) {
	e := newProxyEnv(t)
	e.withChecker(real)
	p := e.proxy()
	e.renderRoutes(p)
	e.reconcile(p)
	job := e.onlyCheckJob()
	e.ran(job, 0, "")
	e.reconcile(p)

	if err := e.k8s.Delete(e.ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
		t.Fatal(err)
	}
	e.reconcile(p)
	e.reconcile(p)
	if n := len(e.checkJobs()); n != 0 {
		t.Errorf("%d check Jobs after the Job of a passed check was cleaned up", n)
	}
	wantCondition(t, p, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
}

func TestProxy_NewerSpecReplacesAPendingCheck(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running()
	e.withChecker(real)

	e.debug(p, "debug")
	e.reconcile(p)
	old := e.onlyCheckJob()
	e.debug(p, "trace")
	e.reconcile(p)

	jobs := e.checkJobs()
	if len(jobs) != 1 || jobs[0].Name == old.Name {
		names := []string{}
		for _, j := range jobs {
			names = append(names, j.Name)
		}
		t.Errorf("check Jobs are %v, want only the one for the newer spec, not %s", names, old.Name)
	}
}

func TestProxy_ImageChangeIsChecked(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running()
	e.withChecker(real)
	e.reconcile(p)
	e.ran(e.onlyCheckJob(), 0, "")
	e.reconcile(p)
	passed := e.onlyCheckJob()

	e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) { s.Image = "example.test/synapse:2.0.0" })
	e.reconcile(p)

	job := e.onlyCheckJob()
	if job.Name == passed.Name {
		t.Fatal("a new image reused the check of the old one")
	}
	if got := job.Spec.Template.Spec.Containers[0].Image; got != "example.test/synapse:2.0.0" {
		t.Errorf("the check runs %q, not the image the pods will", got)
	}
	if got := e.deployment().Spec.Template.Spec.Containers[0].Image; got != "example.test/synapse:1.0.0" {
		t.Errorf("the Deployment runs %q before the new image was checked", got)
	}
	e.ran(job, 0, "")
	e.reconcile(p)
	if got := e.deployment().Spec.Template.Spec.Containers[0].Image; got != "example.test/synapse:2.0.0" {
		t.Errorf("the Deployment runs %q after the check passed", got)
	}
}

func TestProxy_CheckThatCannotRun(t *testing.T) {
	late := func() time.Time { return time.Now().Add(3 * time.Minute) }
	for name, tc := range map[string]struct {
		policy synapsev1alpha1.ConfigCheckPolicy
		// ends is how the check goes wrong once its Job exists.
		ends func(e *proxyEnv, job batchv1.Job)
	}{
		"IfPossible, no verdict": {synapsev1alpha1.ConfigCheckIfPossible, func(*proxyEnv, batchv1.Job) {}},
		"IfPossible, exit 2":     {synapsev1alpha1.ConfigCheckIfPossible, func(e *proxyEnv, j batchv1.Job) { e.ran(j, 2, "usage: synapse") }},
		"Required, no verdict":   {synapsev1alpha1.ConfigCheckRequired, func(*proxyEnv, batchv1.Job) {}},
		"Required, exit 2":       {synapsev1alpha1.ConfigCheckRequired, func(e *proxyEnv, j batchv1.Job) { e.ran(j, 2, "usage: synapse") }},
	} {
		t.Run(name, func(t *testing.T) {
			e := newProxyEnv(t)
			p := e.running(e.policy(tc.policy))
			first := e.configSecretName()
			now := real
			events := e.withChecker(func() time.Time { return now() })

			e.debug(p, "debug")
			e.reconcile(p)
			tc.ends(e, e.onlyCheckJob())
			now = late
			res := e.reconcile(p)

			if tc.policy == synapsev1alpha1.ConfigCheckIfPossible {
				if e.configSecretName() == first {
					t.Error("the config was held although the check could not run")
				}
				if st := p.Status.ConfigCheck; st == nil || st.Result != synapsev1alpha1.ConfigCheckNotRun {
					t.Errorf("status.configCheck is %+v", st)
				}
				if !hasEvent(drain(events), "Warning CheckConfigNotRun") {
					t.Error("no Warning event CheckConfigNotRun")
				}
				return
			}
			if e.configSecretName() != first {
				t.Error("an unchecked config was applied under policy Required")
			}
			wantCondition(t, p, ConditionConfigValid, metav1.ConditionUnknown, ReasonCheckConfigNotRun)
			if res.RequeueAfter != 5*time.Minute {
				t.Errorf("requeue after %v, want 5m", res.RequeueAfter)
			}
		})
	}
}

func TestProxy_ImagePullHoldsUnderBothPolicies(t *testing.T) {
	for _, policy := range []synapsev1alpha1.ConfigCheckPolicy{synapsev1alpha1.ConfigCheckIfPossible, synapsev1alpha1.ConfigCheckRequired} {
		t.Run(string(policy), func(t *testing.T) {
			e := newProxyEnv(t)
			p := e.running(e.policy(policy))
			first := e.configSecretName()
			e.withChecker(real)

			e.debug(p, "debug")
			e.reconcile(p)
			e.stuck(e.onlyCheckJob(), "ImagePullBackOff")
			e.reconcile(p)

			if e.configSecretName() != first {
				t.Error("the config was applied although the image cannot be pulled")
			}
			c := wantCondition(t, p, ConditionConfigValid, metav1.ConditionUnknown, ReasonCheckImageNotPulled)
			if !strings.Contains(c.Message, "ImagePullBackOff") {
				t.Errorf("message is %q", c.Message)
			}
		})
	}
}

func TestProxy_CheckOff(t *testing.T) {
	e := newProxyEnv(t)
	e.withChecker(real)
	p := e.running(e.policy(synapsev1alpha1.ConfigCheckOff))
	first := e.configSecretName()

	e.debug(p, "debug")
	e.reconcile(p)

	if n := len(e.checkJobs()); n != 0 {
		t.Errorf("%d check Jobs with the check off", n)
	}
	if e.configSecretName() == first {
		t.Error("the new config was not applied")
	}
	if p.Status.ConfigCheck != nil {
		t.Errorf("status.configCheck is %+v with the check off", p.Status.ConfigCheck)
	}
}

func TestProxy_ForbiddenJobsStillApply(t *testing.T) {
	forbidden := func(t *testing.T, e *proxyEnv) {
		wc, err := client.NewWithWatch(apiServer(t), client.Options{Scheme: proxyTestScheme(t)})
		if err != nil {
			t.Fatal(err)
		}
		c := interceptor.NewClient(wc, interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*batchv1.Job); ok {
					return apierrors.NewForbidden(schema.GroupResource{Group: "batch", Resource: "jobs"}, obj.GetName(), nil)
				}
				return c.Create(ctx, obj, opts...)
			},
		})
		e.proxies.Checker = &jobChecker{Client: c, Reader: e.k8s}
	}
	t.Run("IfPossible", func(t *testing.T) {
		e := newProxyEnv(t)
		p := e.running()
		first := e.configSecretName()
		events := e.withChecker(real)
		forbidden(t, e)

		e.debug(p, "debug")
		e.reconcile(p)

		if e.configSecretName() == first {
			t.Error("the config was held back because Jobs are forbidden")
		}
		if !hasEvent(drain(events), "Warning CheckConfigNotRun") {
			t.Error("no Warning event CheckConfigNotRun")
		}
	})
	t.Run("Required", func(t *testing.T) {
		e := newProxyEnv(t)
		p := e.running(e.policy(synapsev1alpha1.ConfigCheckRequired))
		first := e.configSecretName()
		e.withChecker(real)
		forbidden(t, e)

		e.debug(p, "debug")
		res := e.reconcile(p)

		if e.configSecretName() != first {
			t.Error("an unchecked config was applied under policy Required")
		}
		wantCondition(t, p, ConditionConfigValid, metav1.ConditionUnknown, ReasonCheckConfigNotRun)
		if res.RequeueAfter != 5*time.Minute {
			t.Errorf("requeue after %v, want 5m", res.RequeueAfter)
		}
	})
}

func TestSetupProxyControllers_WiresTheChecker(t *testing.T) {
	mgr, err := ctrl.NewManager(apiServer(t), ctrl.Options{
		Scheme:  proxyTestScheme(t),
		Metrics: metricsserver.Options{BindAddress: "0"},
	})
	if err != nil {
		t.Fatal(err)
	}
	r := newProxyReconciler(mgr, "")
	jc, ok := r.Checker.(*jobChecker)
	if !ok || jc.Client == nil || jc.Reader == nil {
		t.Fatalf("the proxy controller's checker is %#v, want a jobChecker with a client and a reader", r.Checker)
	}
	if r.NoJobs {
		t.Error("the proxy controller does not watch Jobs although it may")
	}
}

func TestSetupProxyControllers_WithoutJobAccessChecksNothing(t *testing.T) {
	mgr, err := ctrl.NewManager(apiServer(t), ctrl.Options{
		Scheme:  proxyTestScheme(t),
		Metrics: metricsserver.Options{BindAddress: "0"},
	})
	if err != nil {
		t.Fatal(err)
	}
	r := newProxyReconciler(mgr, "list, watch")
	if !r.NoJobs {
		t.Error("the proxy controller watches Jobs it may not list")
	}
	res, err := r.Checker.Check(context.Background(), testCheckInput())
	if err != nil {
		t.Fatal(err)
	}
	if res.State != checkNotRun {
		t.Fatalf("verdict is %v, want not run", res.State)
	}
	for _, want := range []string{"list, watch", "jobs", proxyInstall, "restart the operator"} {
		if !strings.Contains(res.Message, want) {
			t.Errorf("message %q lacks %q", res.Message, want)
		}
	}
}

// An operator whose role has no rule for Jobs, found as the operator finds it
// out before it starts.
func TestProxy_NoRuleForJobsStillApplies(t *testing.T) {
	role, _ := loadProxyRole(t)
	var older []grant
	for _, g := range grantsOf(t, role) {
		if g.group != "batch" || g.resource != "jobs" {
			older = append(older, g)
		}
	}
	missingJobs := func(t *testing.T) string {
		name := fmt.Sprintf("proxy-role-%d", rbacTestRuns.Add(1))
		cfg, _ := operatorHolding(t, rbacAdmin(t), roleOf(name, older), bindingOf(name))
		as, err := client.New(cfg, client.Options{Scheme: proxyTestScheme(t)})
		if err != nil {
			t.Fatal(err)
		}
		missing, err := CheckJobAccess(context.Background(), as, "")
		if err != nil {
			t.Fatal(err)
		}
		return missing
	}
	t.Run("IfPossible", func(t *testing.T) {
		e := newProxyEnv(t)
		p := e.running()
		first := e.configSecretName()
		events := e.withChecker(real)
		e.proxies.Checker = noJobsChecker{Missing: missingJobs(t), Install: proxyInstall}

		e.debug(p, "debug")
		e.reconcile(p)

		if e.configSecretName() == first {
			t.Error("the config was held back because Jobs cannot be used")
		}
		if !hasEvent(drain(events), "Warning CheckConfigNotRun") {
			t.Error("no Warning event CheckConfigNotRun")
		}
		if n := len(e.checkJobs()); n != 0 {
			t.Errorf("%d check Jobs", n)
		}
	})
	t.Run("Required", func(t *testing.T) {
		e := newProxyEnv(t)
		p := e.running(e.policy(synapsev1alpha1.ConfigCheckRequired))
		first := e.configSecretName()
		e.withChecker(real)
		e.proxies.Checker = noJobsChecker{Missing: missingJobs(t), Install: proxyInstall}

		e.debug(p, "debug")
		res := e.reconcile(p)

		if e.configSecretName() != first {
			t.Error("an unchecked config was applied under policy Required")
		}
		c := wantCondition(t, p, ConditionConfigValid, metav1.ConditionUnknown, ReasonCheckConfigNotRun)
		if !strings.Contains(c.Message, "jobs") {
			t.Errorf("message is %q", c.Message)
		}
		if res.RequeueAfter != 5*time.Minute {
			t.Errorf("requeue after %v, want 5m", res.RequeueAfter)
		}
	})
}

// Under Required the retry runs a new check. It does not read again what the
// last one left behind.
func TestProxy_RequiredRetryRunsANewCheck(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running(e.policy(synapsev1alpha1.ConfigCheckRequired))
	first := e.configSecretName()
	now := real
	e.withChecker(func() time.Time { return now() })

	e.debug(p, "debug")
	e.reconcile(p)
	old := e.onlyCheckJob()
	e.ran(old, 2, "usage: synapse")
	e.reconcile(p)
	if e.onlyCheckJob().UID != old.UID {
		t.Fatal("the Job was replaced before the retry")
	}

	now = func() time.Time { return time.Now().Add(checkNotRunRetry + time.Minute) }
	res := e.reconcile(p)

	job := e.onlyCheckJob()
	if job.UID == old.UID {
		t.Fatal("the retry read the Job of the last check again")
	}
	wantCondition(t, p, ConditionConfigValid, metav1.ConditionUnknown, ReasonCheckPending)
	if res.RequeueAfter != checkPendingRetry {
		t.Errorf("requeue after %v, want %v", res.RequeueAfter, checkPendingRetry)
	}
	// What the garbage collector does with the pod of a Job that is gone.
	if err := e.k8s.Delete(e.ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: old.Name + "-pod"}}); err != nil {
		t.Fatal(err)
	}
	// And with the candidate it owned, which the new Job's pod must not read.
	if err := e.k8s.Delete(e.ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: old.Name}}); client.IgnoreNotFound(err) != nil {
		t.Fatal(err)
	}
	now = real     // the new Job is young again
	e.reconcile(p) // the new candidate, which the pod needs
	e.ran(job, 0, "")
	e.reconcile(p)
	if e.configSecretName() == first {
		t.Error("the config was not applied once the new check passed")
	}
}
