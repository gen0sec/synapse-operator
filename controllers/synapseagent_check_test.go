package controllers

import (
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	kptr "k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// withChecker makes the agent controller check configurations as it does in
// the operator, and returns what it says in events.
func (e *agentEnv) withChecker(now func() time.Time) *record.FakeRecorder {
	e.t.Helper()
	events := record.NewFakeRecorder(50)
	e.agents.Recorder = events
	e.agents.Checker = &jobChecker{Client: e.k8s, Reader: e.k8s, Now: now}
	return events
}

func (e *agentEnv) checkJobs() []batchv1.Job {
	e.t.Helper()
	var list batchv1.JobList
	if err := e.k8s.List(e.ctx, &list, client.InNamespace(e.ns), client.MatchingLabels{proxyPartLabel: proxyPartCheck}); err != nil {
		e.t.Fatal(err)
	}
	return list.Items
}

func (e *agentEnv) onlyCheckJob() batchv1.Job {
	e.t.Helper()
	jobs := e.checkJobs()
	if len(jobs) != 1 {
		e.t.Fatalf("want one check Job, have %d", len(jobs))
	}
	return jobs[0]
}

func (e *agentEnv) ran(job batchv1.Job, exit int32, message string) {
	e.t.Helper()
	e.pod(job, corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: exit, Message: message}})
}

func (e *agentEnv) pod(job batchv1.Job, state corev1.ContainerState) {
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

func (e *agentEnv) level(a *synapsev1alpha1.SynapseAgent, level string) {
	e.t.Helper()
	e.edit(a, func(s *synapsev1alpha1.SynapseAgentSpec) { s.Logging = &synapsev1alpha1.AgentLoggingSpec{Level: level} })
}

func (e *agentEnv) checkPolicy(policy synapsev1alpha1.ConfigCheckPolicy) func(*synapsev1alpha1.SynapseAgentSpec) {
	return func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.ConfigCheck = &synapsev1alpha1.ConfigCheckSpec{Policy: policy}
	}
}

func withHomeNet(nets ...string) func(*synapsev1alpha1.SynapseAgentSpec) {
	return func(s *synapsev1alpha1.SynapseAgentSpec) { s.IDS = &synapsev1alpha1.AgentIDSSpec{HomeNet: nets} }
}

func TestAgent_RefusedCheckKeepsTheSecretAndTheDaemonSet(t *testing.T) {
	e := newAgentEnv(t)
	a := e.running()
	secret, ds := e.configSecret(), e.daemonSet()
	hash := a.Status.ConfigHash
	e.withChecker(real)

	e.level(a, "debug")
	e.reconcile(a)
	job := e.onlyCheckJob()
	e.ran(job, 1, "warning: rules missing\nerror: logging: unknown field\n")
	e.reconcile(a)

	c := wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionFalse, ReasonCheckConfigFailed)
	if !strings.Contains(c.Message, "error: logging: unknown field") || strings.Contains(c.Message, "warning:") {
		t.Errorf("message is %q", c.Message)
	}
	wantAgentCondition(t, a, ConditionReady, metav1.ConditionFalse, ReasonConfigInvalid)
	if e.daemonSet().ResourceVersion != ds.ResourceVersion {
		t.Error("the DaemonSet was written although Synapse refused the config")
	}
	if e.configSecret().ResourceVersion != secret.ResourceVersion {
		t.Error("the config Secret was written although Synapse refused the config")
	}
	if a.Status.ConfigHash != hash {
		t.Errorf("configHash moved to %q", a.Status.ConfigHash)
	}
	if st := a.Status.ConfigCheck; st == nil || st.Result != synapsev1alpha1.ConfigCheckFailed {
		t.Errorf("status.configCheck is %+v", st)
	}

	// The Job is gone and the verdict stands: no second run of the same check.
	if err := e.k8s.Delete(e.ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
		t.Fatal(err)
	}
	e.reconcile(a)
	if len(e.checkJobs()) != 0 {
		t.Error("a refused configuration was checked again")
	}
	c = wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionFalse, ReasonCheckConfigFailed)
	if !strings.Contains(c.Message, "error: logging: unknown field") {
		t.Errorf("the refusal's message was lost: %q", c.Message)
	}
	if e.daemonSet().ResourceVersion != ds.ResourceVersion {
		t.Error("the DaemonSet was written on a later reconcile")
	}
}

func TestAgent_PassedCheckRollsThePods(t *testing.T) {
	e := newAgentEnv(t)
	a := e.running()
	before := e.daemonSet().Spec.Template.Annotations[agentRestartHashAnnotation]
	e.withChecker(real)

	e.level(a, "debug")
	e.reconcile(a)
	if got := e.daemonSet().Spec.Template.Annotations[agentRestartHashAnnotation]; got != before {
		t.Fatal("the pods were given the config before the check had a verdict")
	}
	e.ran(e.onlyCheckJob(), 0, "")
	e.reconcile(a)

	if got := e.daemonSet().Spec.Template.Annotations[agentRestartHashAnnotation]; got == before {
		t.Error("the passed config did not reach the DaemonSet")
	}
	if !strings.Contains(e.config(), "level: debug") {
		t.Error("the Secret was not written")
	}
	wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
	if st := a.Status.ConfigCheck; st == nil || st.Result != synapsev1alpha1.ConfigCheckPassed {
		t.Errorf("status.configCheck is %+v", st)
	}
}

// A hot change reaches the pods through kubelet and not through a restart:
// there is nothing for Synapse to refuse at startup, so no Job runs.
func TestAgent_HotChangeRunsNoCheck(t *testing.T) {
	e := newAgentEnv(t)
	a := e.running(withHomeNet("10.0.0.0/8"))
	e.withChecker(real)

	// A restart field is checked: the control that the gate is on.
	e.level(a, "debug")
	e.reconcile(a)
	e.ran(e.onlyCheckJob(), 0, "")
	e.reconcile(a)
	secret, ds := e.configSecret(), e.daemonSet()

	e.edit(a, func(s *synapsev1alpha1.SynapseAgentSpec) { s.IDS.HomeNet = []string{"10.0.0.0/8", "192.0.2.0/24"} })
	e.reconcile(a)

	if n := len(e.checkJobs()); n != 1 {
		t.Errorf("%d check Jobs, want the one of the restart field", n)
	}
	got := e.configSecret()
	if got.UID != secret.UID || !strings.Contains(string(got.Data[agentConfigKey]), "192.0.2.0/24") {
		t.Errorf("the Secret was not updated in place:\n%s", got.Data[agentConfigKey])
	}
	if e.daemonSet().ResourceVersion != ds.ResourceVersion {
		t.Error("a hot change touched the DaemonSet")
	}
	wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
}

// The image is part of the key, so a new image is checked against the config
// that is running, and the running DaemonSet keeps its image until it passes.
func TestAgent_ImageChangeIsChecked(t *testing.T) {
	e := newAgentEnv(t)
	a := e.running(withHomeNet("10.0.0.0/8"))
	current := e.config()
	e.withChecker(real)

	e.edit(a, func(s *synapsev1alpha1.SynapseAgentSpec) { s.Image = "example.test/synapse:2.0.0" })
	e.reconcile(a)

	job := e.onlyCheckJob()
	if got := job.Spec.Template.Spec.Containers[0].Image; got != "example.test/synapse:2.0.0" {
		t.Errorf("the check runs %q", got)
	}
	e.reconcile(a) // the candidate is created once the Job has a UID
	var candidate corev1.Secret
	if !e.get(job.Name, &candidate) {
		t.Fatal("no candidate Secret")
	}
	if got := string(candidate.Data[agentConfigKey]); got != current {
		t.Errorf("the candidate config is not the current one:\n%s", got)
	}
	if got := e.daemonSet().Spec.Template.Spec.Containers[0].Image; got != "example.test/synapse:1.0.0" {
		t.Errorf("the DaemonSet runs %q before the check passed", got)
	}

	e.ran(job, 0, "")
	e.reconcile(a)
	if got := e.daemonSet().Spec.Template.Spec.Containers[0].Image; got != "example.test/synapse:2.0.0" {
		t.Errorf("the DaemonSet runs %q after the check passed", got)
	}
}

// While a key is refused its hot changes wait too, as they do for an invalid
// spec: the Secret is what the running pods read.
func TestAgent_HotChangeIsHeldWhileTheCheckIsRefused(t *testing.T) {
	e := newAgentEnv(t)
	a := e.running(withHomeNet("10.0.0.0/8"))
	e.withChecker(real)

	e.level(a, "debug")
	e.reconcile(a)
	e.ran(e.onlyCheckJob(), 1, "error: nope\n")
	e.reconcile(a)
	secret, ds := e.configSecret(), e.daemonSet()

	e.edit(a, func(s *synapsev1alpha1.SynapseAgentSpec) { s.IDS.HomeNet = []string{"10.0.0.0/8", "192.0.2.0/24"} })
	e.reconcile(a)

	if e.configSecret().ResourceVersion != secret.ResourceVersion || e.daemonSet().ResourceVersion != ds.ResourceVersion {
		t.Error("a hot change was written while the config was refused")
	}
	if n := len(e.checkJobs()); n != 1 {
		t.Errorf("%d check Jobs: the hot change started one", n)
	}
	c := wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionFalse, ReasonCheckConfigFailed)
	if !strings.Contains(c.Message, "error: nope") {
		t.Errorf("the refusal's message was lost: %q", c.Message)
	}
}

func TestAgent_CheckMirrorsOnlyConfigVolumes(t *testing.T) {
	e := newAgentEnv(t)
	e.withChecker(real)
	a := e.agent(func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.HostNetwork = kptr.To(true)
		s.HostPID = kptr.To(true)
		s.Logging = &synapsev1alpha1.AgentLoggingSpec{Eve: &synapsev1alpha1.EveLogSpec{Enabled: true, Output: "file", HostPath: "/var/log/x"}}
		s.EastWest = &synapsev1alpha1.AgentEastWestSpec{Baseline: &synapsev1alpha1.EdgeBaselineSpec{Enabled: true}}
		s.Volumes = []corev1.Volume{
			{Name: "rules", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "my-rules"}}}},
			{Name: "token", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "my-token"}}},
			{Name: "mix", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{
				{ConfigMap: &corev1.ConfigMapProjection{LocalObjectReference: corev1.LocalObjectReference{Name: "my-rules"}}}}}}},
			{Name: "host", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/etc"}}},
			{Name: "scratch", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		}
		s.VolumeMounts = []corev1.VolumeMount{
			{Name: "rules", MountPath: "/etc/rules"},
			{Name: "token", MountPath: "/etc/token"},
			{Name: "mix", MountPath: "/etc/mix"},
			{Name: "host", MountPath: "/host-etc"},
			{Name: "scratch", MountPath: "/scratch"},
		}
	})
	e.reconcile(a)
	// Nothing about a running agent is needed: the first config is checked too.
	pod := e.onlyCheckJob().Spec.Template.Spec

	if pod.HostNetwork || pod.HostPID || pod.HostIPC {
		t.Error("the check pod is on the host namespaces")
	}
	vols := map[string]corev1.Volume{}
	for _, v := range pod.Volumes {
		vols[v.Name] = v
		if v.HostPath != nil {
			t.Errorf("volume %q is a hostPath", v.Name)
		}
	}
	for _, name := range []string{"rules", "token", "mix"} {
		if _, ok := vols[name]; !ok {
			t.Errorf("the user's volume %q is not in the check", name)
		}
	}
	for _, name := range []string{"host", "scratch", "data", "bpffs", "debugfs", "modules", "eve-log", agentBaselineVolume} {
		if _, ok := vols[name]; ok {
			t.Errorf("volume %q is in the check", name)
		}
	}
	if cfg := vols["config"]; cfg.Secret == nil || cfg.Secret.SecretName == e.name+"-config" {
		t.Errorf("the config volume is %+v, want the candidate Secret", cfg.VolumeSource)
	}
	mounts := map[string]corev1.VolumeMount{}
	for _, m := range pod.Containers[0].VolumeMounts {
		mounts[m.Name] = m
		if _, ok := vols[m.Name]; !ok {
			t.Errorf("mount %q has no volume", m.Name)
		}
		if !m.ReadOnly {
			t.Errorf("mount %q is writable", m.Name)
		}
	}
	for _, name := range []string{"rules", "token", "mix", "config"} {
		if _, ok := mounts[name]; !ok {
			t.Errorf("no mount of %q", name)
		}
	}
	if c := pod.Containers[0]; c.SecurityContext.Privileged == nil || *c.SecurityContext.Privileged || len(c.SecurityContext.Capabilities.Add) > 0 {
		t.Error("the check pod is privileged")
	}
	if a := pod.Containers[0].Args; strings.Join(a, " ") != "--config "+agentConfigDir+"/"+agentConfigKey+" --check-config" {
		t.Errorf("args are %v", a)
	}
}

// The candidate Secret holds the whole candidate, and the Job owns it, so its
// time to live takes the Secret with it.
func TestAgent_CheckCandidateIsOwnedByTheJob(t *testing.T) {
	e := newAgentEnv(t)
	e.withChecker(real)
	a := e.agent(withHomeNet("10.0.0.0/8"))
	e.reconcile(a)

	job := e.onlyCheckJob()
	e.reconcile(a) // the candidate is created once the Job has a UID
	var candidate corev1.Secret
	if !e.get(job.Name, &candidate) {
		t.Fatal("no candidate Secret")
	}
	if !metav1.IsControlledBy(&candidate, &job) {
		t.Errorf("the candidate is owned by %+v", candidate.OwnerReferences)
	}
	if !strings.Contains(string(candidate.Data[agentConfigKey]), "10.0.0.0/8") {
		t.Errorf("the candidate does not hold the config:\n%s", candidate.Data[agentConfigKey])
	}
}

func TestAgent_CheckPodIsNotAnAgentPod(t *testing.T) {
	e := newAgentEnv(t)
	e.withChecker(real)
	a := e.agent()
	e.reconcile(a)

	labels := e.onlyCheckJob().Spec.Template.Labels
	if _, ok := labels[agentLabel]; ok {
		t.Errorf("the check pod carries %s and would be taken for an agent pod: %v", agentLabel, labels)
	}
}

func TestAgent_FirstConfigIsCheckedBeforeAnythingIsWritten(t *testing.T) {
	e := newAgentEnv(t)
	e.withChecker(real)
	a := e.agent()
	res := e.reconcile(a)

	e.wantNothingApplied()
	if res.RequeueAfter != 10*time.Second {
		t.Errorf("requeue after %v, want 10s", res.RequeueAfter)
	}
	wantAgentCondition(t, a, ConditionReady, metav1.ConditionFalse, ReasonCheckPending)
}

func TestAgent_PolicyOffRunsNoCheck(t *testing.T) {
	e := newAgentEnv(t)
	e.withChecker(real)
	a := e.running(e.checkPolicy(synapsev1alpha1.ConfigCheckOff))
	e.level(a, "debug")
	e.reconcile(a)

	if n := len(e.checkJobs()); n != 0 {
		t.Errorf("%d check Jobs under policy Off", n)
	}
	if !strings.Contains(e.config(), "level: debug") {
		t.Error("the config was not applied")
	}
}

// An operator that may not use Jobs applies what it cannot check under
// IfPossible, and holds it under Required.
func TestAgent_WithoutJobsConfigurationsAreAppliedUnchecked(t *testing.T) {
	const missing = "list, watch, create"
	t.Run("IfPossible", func(t *testing.T) {
		e := newAgentEnv(t)
		a := e.running()
		events := e.withChecker(real)
		e.agents.Checker = noJobsChecker{Missing: missing, Install: agentRoleInstall}

		e.level(a, "debug")
		e.reconcile(a)

		if !strings.Contains(e.config(), "level: debug") {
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
		e := newAgentEnv(t)
		a := e.running(e.checkPolicy(synapsev1alpha1.ConfigCheckRequired))
		secret := e.configSecret()
		e.withChecker(real)
		e.agents.Checker = noJobsChecker{Missing: missing, Install: agentRoleInstall}

		e.level(a, "debug")
		res := e.reconcile(a)

		if e.configSecret().ResourceVersion != secret.ResourceVersion {
			t.Error("an unchecked config was applied under policy Required")
		}
		c := wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionUnknown, ReasonCheckConfigNotRun)
		if !strings.Contains(c.Message, "config/agent-controller") {
			t.Errorf("message is %q", c.Message)
		}
		if res.RequeueAfter != 5*time.Minute {
			t.Errorf("requeue after %v, want 5m", res.RequeueAfter)
		}
	})
}
