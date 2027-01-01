package controllers

import (
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

func paused(s *synapsev1alpha1.SynapseAgentSpec) { s.Paused = true }

func unpause(s *synapsev1alpha1.SynapseAgentSpec) { s.Paused = false }

// checked takes a new agent through its check Job, which ends with exit.
func (e *agentEnv) checked(a *synapsev1alpha1.SynapseAgent, exit int32, message string) {
	e.t.Helper()
	e.reconcile(a)
	job := e.onlyCheckJob()
	e.reconcile(a) // the candidate, which the pod needs
	e.ran(job, exit, message)
	e.reconcile(a)
}

func wantPaused(t *testing.T, a *synapsev1alpha1.SynapseAgent) {
	t.Helper()
	wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
	c := wantAgentCondition(t, a, ConditionReady, metav1.ConditionFalse, ReasonPaused)
	// Policy Off gets here too, so the message must not speak of a check.
	if !strings.Contains(c.Message, "spec.paused") || strings.Contains(strings.ToLower(c.Message), "check") {
		t.Errorf("Ready message = %q", c.Message)
	}
}

func TestAgentPaused_APassedCheckWritesNothing(t *testing.T) {
	e := newAgentEnv(t)
	events := e.withChecker(real)
	a := e.agent(paused)
	e.checked(a, 0, "")

	wantPaused(t, a)
	e.wantNothingApplied()
	if a.Status.ConfigHash != "" {
		t.Errorf("configHash = %q, want none: no pod is meant to run it", a.Status.ConfigHash)
	}
	if st := a.Status.ConfigCheck; st == nil || st.Result != synapsev1alpha1.ConfigCheckPassed {
		t.Errorf("status.configCheck is %+v", st)
	}
	if got := drain(events); !hasEvent(got, "Normal Paused") {
		t.Errorf("events = %q, want a Normal Paused", got)
	}
}

func TestAgentPaused_WithoutAChecker(t *testing.T) {
	e := newAgentEnv(t)
	a := e.running(paused)
	wantPaused(t, a)
	e.wantNothingApplied()
}

func TestAgentPaused_PolicyOff(t *testing.T) {
	e := newAgentEnv(t)
	e.withChecker(real)
	a := e.running(paused, e.checkPolicy(synapsev1alpha1.ConfigCheckOff))
	wantPaused(t, a)
	e.wantNothingApplied()
	if n := len(e.checkJobs()); n != 0 {
		t.Errorf("%d check Jobs under policy Off", n)
	}
}

func TestAgentPaused_ARunningCheck(t *testing.T) {
	e := newAgentEnv(t)
	e.withChecker(real)
	a := e.running(paused)
	wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionUnknown, ReasonCheckPending)
	wantAgentCondition(t, a, ConditionReady, metav1.ConditionFalse, ReasonCheckPending)
	e.wantNothingApplied()
}

func TestAgentPaused_ARefusedConfig(t *testing.T) {
	e := newAgentEnv(t)
	e.withChecker(real)
	a := e.agent(paused)
	e.checked(a, 1, "error: logging: unknown field\n")
	wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionFalse, ReasonCheckConfigFailed)
	wantAgentCondition(t, a, ConditionReady, metav1.ConditionFalse, ReasonConfigInvalid)
	e.wantNothingApplied()
}

func TestAgentPaused_ANameCollisionWins(t *testing.T) {
	e := newAgentEnv(t)
	e.create(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: "agent-config"}})
	a := e.running(paused)
	wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
	wantAgentCondition(t, a, ConditionReady, metav1.ConditionFalse, ReasonNameCollision)
	if e.get("agent", &appsv1.DaemonSet{}) || e.get("agent", &corev1.ServiceAccount{}) {
		t.Error("a DaemonSet or ServiceAccount was created")
	}
}

// heldUnchecked is what a paused agent says when its check cannot run.
func (e *agentEnv) heldUnchecked(a *synapsev1alpha1.SynapseAgent, res time.Duration, events []string, want, unwanted string) {
	e.t.Helper()
	for _, c := range []*metav1.Condition{
		wantAgentCondition(e.t, a, ConditionConfigValid, metav1.ConditionUnknown, ReasonCheckConfigNotRun),
		wantAgentCondition(e.t, a, ConditionReady, metav1.ConditionFalse, ReasonCheckConfigNotRun),
	} {
		if !strings.Contains(c.Message, want) || (unwanted != "" && strings.Contains(c.Message, unwanted)) {
			e.t.Errorf("%s message = %q, want %q and not %q", c.Type, c.Message, want, unwanted)
		}
	}
	e.wantNothingApplied()
	if res != checkNotRunRetry {
		e.t.Errorf("requeue after %v, want %v", res, checkNotRunRetry)
	}
	if a.Status.ConfigCheck != nil {
		e.t.Errorf("status.configCheck is %+v, want nothing recorded", a.Status.ConfigCheck)
	}
	for _, ev := range events {
		if strings.Contains(ev, "applied without a check") {
			e.t.Errorf("event %q, but nothing was applied", ev)
		}
	}
}

func TestAgentPaused_ACheckThatCannotRunHolds(t *testing.T) {
	for _, tc := range []struct {
		policy         synapsev1alpha1.ConfigCheckPolicy
		want, unwanted string
	}{
		{synapsev1alpha1.ConfigCheckIfPossible, "spec.paused", "policy Required"},
		{synapsev1alpha1.ConfigCheckRequired, "policy Required", ""},
	} {
		t.Run(string(tc.policy), func(t *testing.T) {
			e := newAgentEnv(t)
			events := e.withChecker(real)
			e.agents.Checker = noJobsChecker{Missing: "list, watch, create", Install: agentRoleInstall}
			a := e.agent(paused, e.checkPolicy(tc.policy))
			res := e.reconcile(a)
			e.heldUnchecked(a, res.RequeueAfter, drain(events), tc.want, tc.unwanted)
			for _, c := range a.Status.Conditions {
				if c.Type == ConditionConfigValid && !strings.Contains(c.Message, "config/agent-controller") {
					t.Errorf("message = %q, want why the check did not run", c.Message)
				}
			}
		})
	}
}

// A Job that gave no verdict is run again while paused, as under Required.
func TestAgentPaused_ACheckWithoutAVerdictIsRunAgain(t *testing.T) {
	e := newAgentEnv(t)
	var later time.Duration
	events := e.withChecker(func() time.Time { return time.Now().Add(later) })
	a := e.agent(paused, withVolumes([]corev1.Volume{scratchVolume("scratch")},
		[]corev1.VolumeMount{{Name: "scratch", MountPath: "/mnt/scratch"}}))
	e.reconcile(a)
	first := e.onlyCheckJob()
	e.reconcile(a) // the candidate, which the pod needs
	e.ran(first, 1, "error: cannot open /mnt/scratch/key\n")
	res := e.reconcile(a)
	e.heldUnchecked(a, res.RequeueAfter, drain(events), "spec.paused", "policy Required")

	later = checkNotRunRetry + time.Minute
	e.dropPods()
	e.reconcile(a)
	if got := e.onlyCheckJob(); got.UID == first.UID {
		t.Error("the check that gave no verdict was not run again")
	}
	// Nothing here collects the first check's candidate. Two more passes
	// replace it, so no later test's controller finds it.
	later = 0
	e.reconcile(a)
	e.reconcile(a)
}

// Under IfPossible a stored NotRun stands for what was applied. Pausing asks
// for the verdict, so the check runs again.
func TestAgentPaused_AnAgentAppliedUncheckedIsCheckedAgain(t *testing.T) {
	e := newAgentEnv(t)
	e.withChecker(real)
	jobs := e.agents.Checker
	e.agents.Checker = noJobsChecker{Missing: "list, watch, create", Install: agentRoleInstall}
	a := e.running()
	ds := e.daemonSet()
	if st := a.Status.ConfigCheck; st == nil || st.Result != synapsev1alpha1.ConfigCheckNotRun {
		t.Fatalf("status.configCheck is %+v, want NotRun", st)
	}

	e.agents.Checker = jobs
	e.edit(a, paused)
	e.checked(a, 0, "")
	wantPaused(t, a)
	if st := a.Status.ConfigCheck; st == nil || st.Result != synapsev1alpha1.ConfigCheckPassed {
		t.Errorf("status.configCheck is %+v, want Passed", st)
	}
	if e.daemonSet().ResourceVersion != ds.ResourceVersion {
		t.Error("the DaemonSet was written while paused")
	}
}

func TestAgentPaused_AFixedConfigIsCheckedAgain(t *testing.T) {
	e := newAgentEnv(t)
	e.withChecker(real)
	a := e.agent(paused)
	e.checked(a, 1, "error: logging: unknown field\n")
	wantAgentCondition(t, a, ConditionReady, metav1.ConditionFalse, ReasonConfigInvalid)
	refused := e.onlyCheckJob()

	e.edit(a, func(s *synapsev1alpha1.SynapseAgentSpec) { s.Image = "example.test/synapse:2.0.0" })
	e.dropPods()
	e.reconcile(a)
	wantAgentCondition(t, a, ConditionReady, metav1.ConditionFalse, ReasonCheckPending)
	job := e.onlyCheckJob()
	if job.UID == refused.UID {
		t.Fatal("the fixed configuration is not checked")
	}
	e.reconcile(a) // the candidate, which the pod needs
	e.ran(job, 0, "")
	e.reconcile(a)
	wantPaused(t, a)
	e.wantNothingApplied()
}

func TestAgentPaused_PolicyOffDropsTheVerdict(t *testing.T) {
	e := newAgentEnv(t)
	e.withChecker(real)
	a := e.agent(paused)
	e.checked(a, 0, "")

	e.edit(a, e.checkPolicy(synapsev1alpha1.ConfigCheckOff))
	e.reconcile(a)
	wantPaused(t, a)
	if a.Status.ConfigCheck != nil {
		t.Errorf("status.configCheck is %+v under policy Off", a.Status.ConfigCheck)
	}

	e.edit(a, e.checkPolicy(synapsev1alpha1.ConfigCheckIfPossible))
	e.reconcile(a)
	wantPaused(t, a)
	if st := a.Status.ConfigCheck; st == nil || st.Result != synapsev1alpha1.ConfigCheckPassed {
		t.Errorf("status.configCheck is %+v, want the verdict of the check's Job", st)
	}
	e.wantNothingApplied()
}

func TestAgentPaused_UnpausingAppliesWhatPassed(t *testing.T) {
	e := newAgentEnv(t)
	e.withChecker(real)
	a := e.agent(paused)
	e.checked(a, 0, "")
	e.wantNothingApplied()

	job := e.onlyCheckJob()
	e.dropPods()
	if err := e.k8s.Delete(e.ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
		t.Fatal(err)
	}
	e.edit(a, unpause)
	e.reconcile(a)

	e.configSecret()
	e.daemonSet()
	if !e.get("agent", &corev1.ServiceAccount{}) {
		t.Error("no ServiceAccount")
	}
	if n := len(e.checkJobs()); n != 0 {
		t.Errorf("%d check Jobs after unpausing, want the stored verdict to stand", n)
	}
	if a.Status.ConfigHash == "" {
		t.Error("no configHash")
	}
}

func TestAgentPaused_UnpausingAppliesWhatCouldNotBeChecked(t *testing.T) {
	e := newAgentEnv(t)
	events := e.withChecker(real)
	e.agents.Checker = noJobsChecker{Missing: "list, watch, create", Install: agentRoleInstall}
	a := e.running(paused)
	e.wantNothingApplied()
	drain(events)

	e.edit(a, unpause)
	e.reconcile(a)

	e.daemonSet()
	if !hasEvent(drain(events), "Warning CheckConfigNotRun the configuration was applied without a check") {
		t.Error("no Warning that the configuration was applied without a check")
	}
	if st := a.Status.ConfigCheck; st == nil || st.Result != synapsev1alpha1.ConfigCheckNotRun {
		t.Errorf("status.configCheck is %+v", st)
	}
}

func TestAgentPaused_PausingARunningAgentFreezesWhatItWrote(t *testing.T) {
	e := newAgentEnv(t)
	e.apiKey("k-1")
	cm := e.ruleConfigMap("local-rules", map[string]string{"web.rules": "alert http any any -> any any (msg:\"a\"; sid:1;)\n"})
	a := e.running(withAPIKey, rulesFrom(fromConfigMap("local-rules")))
	secret, ds := e.configSecret(), e.daemonSet()
	hash := a.Status.ConfigHash

	e.edit(a, paused)
	e.edit(a, func(s *synapsev1alpha1.SynapseAgentSpec) { s.Image = "example.test/synapse:2.0.0" })
	change(t, e.k8s, cm, func() { cm.Data["web.rules"] = "alert http any any -> any any (msg:\"b\"; sid:2;)\n" })
	var creds corev1.Secret
	if !e.get("creds", &creds) {
		t.Fatal("no API key Secret")
	}
	change(t, e.k8s, &creds, func() { creds.Data["API_KEY"] = []byte("k-2") })
	e.reconcile(a)

	wantPaused(t, a)
	if e.configSecret().ResourceVersion != secret.ResourceVersion {
		t.Error("the config Secret was written while paused")
	}
	if e.daemonSet().ResourceVersion != ds.ResourceVersion {
		t.Error("the DaemonSet was written while paused")
	}
	if a.Status.ConfigHash != hash {
		t.Errorf("configHash moved to %q, want %q, which the pods run", a.Status.ConfigHash, hash)
	}
}

func TestAgentPaused_DeleteWithRemoveOnDeleteFinishes(t *testing.T) {
	e := newCleanupEnv(t)
	a := e.running(paused, withAPIKey, withCleanup)
	e.wantNothingApplied()

	e.deleteAgent(a)
	e.reconcile(nil)
	if !e.gone() {
		t.Error("the paused agent is held on delete")
	}
	if n := len(e.cleanupJobs()); n != 0 {
		t.Errorf("%d cleanup Jobs for an agent that never ran", n)
	}
}
