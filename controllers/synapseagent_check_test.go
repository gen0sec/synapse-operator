package controllers

import (
	"slices"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	kptr "k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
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

// dropPods removes the pods of finished check Jobs, which nothing here
// garbage-collects.
func (e *agentEnv) dropPods() {
	e.t.Helper()
	var pods corev1.PodList
	if err := e.k8s.List(e.ctx, &pods, client.InNamespace(e.ns)); err != nil {
		e.t.Fatal(err)
	}
	for i := range pods.Items {
		if _, ok := pods.Items[i].Labels[jobNameLabel]; ok {
			if err := e.k8s.Delete(e.ctx, &pods.Items[i]); err != nil {
				e.t.Fatal(err)
			}
		}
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
	e.reconcile(a) // the candidate, which the pod needs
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

// A check Job the API server refuses says the DaemonSet is most likely refused
// too, and the Secret is written in place under the running pods.
func TestAgent_ARefusedCheckJobHoldsTheConfigUnderIfPossible(t *testing.T) {
	e := newAgentEnv(t)
	a := e.running()
	secret, ds := e.configSecret(), e.daemonSet()
	e.withChecker(real)
	e.edit(a, func(s *synapsev1alpha1.SynapseAgentSpec) {
		withVolumes([]corev1.Volume{absItemVolume()},
			[]corev1.VolumeMount{{Name: "rules", MountPath: "/etc/synapse/rules"}})(s)
	})
	e.level(a, "debug")

	res, err := e.agents.Reconcile(e.ctx, ctrl.Request{NamespacedName: e.key()})
	if err != nil {
		t.Errorf("agent reconcile: %v", err)
	}
	if e.configSecret().ResourceVersion != secret.ResourceVersion {
		t.Error("the config Secret was written although the check Job was refused")
	}
	if e.daemonSet().ResourceVersion != ds.ResourceVersion {
		t.Error("the DaemonSet was written")
	}
	if err := e.k8s.Get(e.ctx, e.key(), a); err != nil {
		t.Fatal(err)
	}
	c := wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionUnknown, ReasonCheckConfigNotRun)
	if !strings.Contains(c.Message, refusedJobMessage) {
		t.Errorf("message = %q", c.Message)
	}
	if res.RequeueAfter != checkNotRunRetry {
		t.Errorf("requeue = %s", res.RequeueAfter)
	}
	if st := a.Status.ConfigCheck; st != nil && st.Result == synapsev1alpha1.ConfigCheckNotRun {
		t.Errorf("status.configCheck = %+v", st)
	}

	e.edit(a, func(s *synapsev1alpha1.SynapseAgentSpec) { s.Volumes = []corev1.Volume{rulesConfigMapVolume("rules")} })
	e.reconcile(a)
	job := e.onlyCheckJob()
	e.reconcile(a) // the candidate, which the pod needs
	e.ran(job, 0, "")
	e.reconcile(a)
	if !strings.Contains(e.config(), "level: debug") {
		t.Error("the corrected config was not applied")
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
	e.reconcile(a) // the candidate, which the pod needs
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
	e.reconcile(a) // the candidate, which the pod needs
	e.ran(e.onlyCheckJob(), 1, "error: nope\n")
	e.reconcile(a)
	secret, ds := e.configSecret(), e.daemonSet()

	e.edit(a, func(s *synapsev1alpha1.SynapseAgentSpec) { s.IDS.HomeNet = []string{"10.0.0.0/8", "192.0.2.0/24"} })
	e.reconcile(a)

	// The spec changed, so the refusal is checked again, against the new
	// candidate. Until that has a verdict nothing is written.
	if e.configSecret().ResourceVersion != secret.ResourceVersion || e.daemonSet().ResourceVersion != ds.ResourceVersion {
		t.Error("a hot change was written while the config was refused")
	}
	job := e.onlyCheckJob()
	e.dropPods()
	e.reconcile(a) // the candidate, which the pod needs
	e.ran(job, 1, "error: nope\n")
	e.reconcile(a)
	if e.configSecret().ResourceVersion != secret.ResourceVersion || e.daemonSet().ResourceVersion != ds.ResourceVersion {
		t.Error("a hot change was written while the config was refused")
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
				{ConfigMap: &corev1.ConfigMapProjection{LocalObjectReference: corev1.LocalObjectReference{Name: "my-rules"}}},
				{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Path: "token", Audience: "x"}},
				{Secret: &corev1.SecretProjection{LocalObjectReference: corev1.LocalObjectReference{Name: "my-token"}}},
				{ClusterTrustBundle: &corev1.ClusterTrustBundleProjection{Path: "bundle", Name: kptr.To("trust")}},
				{DownwardAPI: &corev1.DownwardAPIProjection{Items: []corev1.DownwardAPIVolumeFile{{Path: "labels", FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.labels"}}}}},
				{PodCertificate: &corev1.PodCertificateProjection{SignerName: "example.test/signer", KeyType: "ED25519", CredentialBundlePath: "cred"}},
			}}}},
			{Name: "idtoken", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{
				{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Path: "token", Audience: "x"}}}}}},
			{Name: "host", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/etc"}}},
			{Name: "scratch", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		}
		s.VolumeMounts = []corev1.VolumeMount{
			{Name: "rules", MountPath: "/etc/rules"},
			{Name: "token", MountPath: "/etc/token"},
			{Name: "mix", MountPath: "/etc/mix"},
			{Name: "idtoken", MountPath: "/var/run/id"},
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
	// A projection keeps what is configuration. The workload's own identity
	// is not given to a pod that runs under another one.
	if mix := vols["mix"].Projected; mix != nil {
		var kinds []string
		for _, src := range mix.Sources {
			switch {
			case src.ConfigMap != nil:
				kinds = append(kinds, "configMap")
			case src.Secret != nil:
				kinds = append(kinds, "secret")
			case src.DownwardAPI != nil:
				kinds = append(kinds, "downwardAPI")
			default:
				kinds = append(kinds, "other")
			}
		}
		if got := strings.Join(kinds, ","); got != "configMap,secret,downwardAPI" {
			t.Errorf("the projected sources are %s, want configMap,secret,downwardAPI", got)
		}
	}
	for _, v := range pod.Volumes {
		if v.Projected == nil {
			continue
		}
		for _, src := range v.Projected.Sources {
			if src.ServiceAccountToken != nil || src.ClusterTrustBundle != nil || src.PodCertificate != nil {
				t.Errorf("volume %q projects an identity", v.Name)
			}
		}
	}
	for _, name := range []string{"host", "scratch", "idtoken", "data", "bpffs", "debugfs", "modules", "eve-log", agentBaselineVolume} {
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

func cmVolume(name, cm string) corev1.Volume {
	return corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: cm}}}}
}

func scratchVolume(name string) corev1.Volume {
	return corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}
}

// The agent reads its files as root, with no capabilities. A check as another
// user would refuse a `*_file` secret that only root can read.
func TestAgent_CheckPodRunsAsRoot(t *testing.T) {
	e := newAgentEnv(t)
	e.withChecker(real)
	a := e.agent()
	e.reconcile(a)

	pod := e.onlyCheckJob().Spec.Template.Spec
	psc := pod.SecurityContext
	if psc == nil || kptr.Deref(psc.RunAsUser, -1) != 0 || kptr.Deref(psc.RunAsGroup, -1) != 0 || kptr.Deref(psc.RunAsNonRoot, true) {
		t.Errorf("the pod's security context is %+v, want root", psc)
	}
	if psc.SeccompProfile == nil || psc.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Errorf("seccomp is %+v", psc.SeccompProfile)
	}
	c := pod.Containers[0].SecurityContext
	if c == nil || kptr.Deref(c.Privileged, true) || kptr.Deref(c.AllowPrivilegeEscalation, true) || !kptr.Deref(c.ReadOnlyRootFilesystem, false) ||
		kptr.Deref(c.RunAsNonRoot, true) || c.Capabilities == nil || len(c.Capabilities.Drop) != 1 || c.Capabilities.Drop[0] != "ALL" || len(c.Capabilities.Add) != 0 {
		t.Errorf("the container's security context is %+v", c)
	}
	if pod.HostNetwork || pod.HostPID || pod.HostIPC || kptr.Deref(pod.AutomountServiceAccountToken, true) {
		t.Error("the check pod has host access or a token")
	}
	if got := e.onlyCheckJob().Annotations[checkKeyAnnotation]; got == "" {
		t.Error("no key")
	}
}

// A volume the check cannot mirror may be what Synapse refused for, so the
// refusal is not a verdict.
func TestAgent_RefusalWithAnUnmirroredVolumeIsNotRun(t *testing.T) {
	withVolumes := func(volumes ...corev1.Volume) func(*synapsev1alpha1.SynapseAgentSpec) {
		return func(s *synapsev1alpha1.SynapseAgentSpec) {
			s.Volumes = volumes
			for _, v := range volumes {
				s.VolumeMounts = append(s.VolumeMounts, corev1.VolumeMount{Name: v.Name, MountPath: "/mnt/" + v.Name})
			}
		}
	}
	t.Run("IfPossible", func(t *testing.T) {
		e := newAgentEnv(t)
		a := e.running(withVolumes(cmVolume("rules", "my-rules"), scratchVolume("scratch")))
		events := e.withChecker(real)

		e.level(a, "debug")
		e.reconcile(a)
		e.reconcile(a) // the candidate, which the pod needs
		e.ran(e.onlyCheckJob(), 1, "error: cannot open /mnt/scratch/key\n")
		e.reconcile(a)

		if !strings.Contains(e.config(), "level: debug") {
			t.Error("the config was held back by a refusal that may come from a volume the check lacks")
		}
		wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
		if st := a.Status.ConfigCheck; st == nil || st.Result != synapsev1alpha1.ConfigCheckNotRun {
			t.Errorf("status.configCheck is %+v", st)
		}
		var warning string
		for _, ev := range drain(events) {
			if strings.HasPrefix(ev, "Warning CheckConfigNotRun") {
				warning = ev
			}
		}
		if !strings.Contains(warning, "scratch") || strings.Contains(warning, "rules") {
			t.Errorf("the Warning is %q, want it to name scratch and only scratch", warning)
		}
	})
	t.Run("Required", func(t *testing.T) {
		e := newAgentEnv(t)
		a := e.running(e.checkPolicy(synapsev1alpha1.ConfigCheckRequired), withVolumes(scratchVolume("scratch")))
		secret := e.configSecret()
		e.withChecker(real)

		e.level(a, "debug")
		e.reconcile(a)
		e.reconcile(a) // the candidate, which the pod needs
		e.ran(e.onlyCheckJob(), 1, "error: nope\n")
		res := e.reconcile(a)

		if e.configSecret().ResourceVersion != secret.ResourceVersion {
			t.Error("an unverified config was applied under policy Required")
		}
		c := wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionUnknown, ReasonCheckConfigNotRun)
		if !strings.Contains(c.Message, "scratch") {
			t.Errorf("message is %q", c.Message)
		}
		if res.RequeueAfter != 5*time.Minute {
			t.Errorf("requeue after %v, want 5m", res.RequeueAfter)
		}
	})
	t.Run("a pass stands", func(t *testing.T) {
		e := newAgentEnv(t)
		a := e.running(withVolumes(scratchVolume("scratch")))
		e.withChecker(real)

		e.level(a, "debug")
		e.reconcile(a)
		e.reconcile(a) // the candidate, which the pod needs
		e.ran(e.onlyCheckJob(), 0, "")
		e.reconcile(a)

		if st := a.Status.ConfigCheck; st == nil || st.Result != synapsev1alpha1.ConfigCheckPassed {
			t.Errorf("status.configCheck is %+v", st)
		}
	})
	t.Run("only mirrored volumes still refuse", func(t *testing.T) {
		e := newAgentEnv(t)
		a := e.running(withVolumes(cmVolume("rules", "my-rules")))
		secret := e.configSecret()
		e.withChecker(real)

		e.level(a, "debug")
		e.reconcile(a)
		e.reconcile(a) // the candidate, which the pod needs
		e.ran(e.onlyCheckJob(), 1, "error: nope\n")
		e.reconcile(a)

		if e.configSecret().ResourceVersion != secret.ResourceVersion {
			t.Error("a refused config was written")
		}
		wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionFalse, ReasonCheckConfigFailed)
	})
}

// The mounts and volumes decide what Synapse reads, so they are in the key.
// A refusal caused by a mount ends when the mount is fixed.
func TestAgent_FixingTheMountIsChecked(t *testing.T) {
	e := newAgentEnv(t)
	a := e.running(func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.Volumes = []corev1.Volume{cmVolume("rules", "my-rules")}
		s.VolumeMounts = []corev1.VolumeMount{{Name: "rules", MountPath: "/etc/wrong"}}
	})
	e.withChecker(real)

	e.level(a, "debug")
	e.reconcile(a)
	first := e.onlyCheckJob()
	e.reconcile(a) // the candidate, which the pod needs
	e.ran(first, 1, "error: rules: no such file\n")
	e.reconcile(a)
	wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionFalse, ReasonCheckConfigFailed)

	e.edit(a, func(s *synapsev1alpha1.SynapseAgentSpec) { s.VolumeMounts[0].MountPath = "/etc/rules" })
	e.reconcile(a)
	var second batchv1.Job
	for _, j := range e.checkJobs() {
		if j.Name != first.Name {
			second = j
		}
	}
	if second.Name == "" {
		t.Fatal("fixing the mount started no new check")
	}
	e.reconcile(a) // the candidate, which the pod needs
	e.ran(second, 0, "")
	e.reconcile(a)

	if !strings.Contains(e.config(), "level: debug") {
		t.Error("the config stayed held after the mount was fixed")
	}
	wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
}

// A volume change rolls the DaemonSet, so it is checked first.
func TestAgent_VolumeChangeIsCheckedBeforeTheRoll(t *testing.T) {
	e := newAgentEnv(t)
	e.withChecker(real)
	a := e.agent(func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.Volumes = []corev1.Volume{cmVolume("rules", "my-rules")}
		s.VolumeMounts = []corev1.VolumeMount{{Name: "rules", MountPath: "/etc/rules"}}
	})
	e.reconcile(a)
	e.ran(e.onlyCheckJob(), 0, "")
	e.reconcile(a)
	e.dropPods()
	ds := e.daemonSet()
	before := e.onlyCheckJob()

	e.edit(a, func(s *synapsev1alpha1.SynapseAgentSpec) { s.Volumes[0] = cmVolume("rules", "other-rules") })
	e.reconcile(a)

	var job batchv1.Job
	for _, j := range e.checkJobs() {
		if j.Name != before.Name {
			job = j
		}
	}
	if job.Name == "" {
		t.Fatal("a volume change started no check")
	}
	if e.daemonSet().ResourceVersion != ds.ResourceVersion {
		t.Fatal("the DaemonSet rolled to the new volume before it was checked")
	}
	var vols []string
	for _, v := range job.Spec.Template.Spec.Volumes {
		if v.ConfigMap != nil {
			vols = append(vols, v.ConfigMap.Name)
		}
	}
	if !slices.Contains(vols, "other-rules") {
		t.Errorf("the check mounts %v, want the new volume", vols)
	}
	e.ran(job, 0, "")
	e.reconcile(a)
	if e.daemonSet().ResourceVersion == ds.ResourceVersion {
		t.Error("the DaemonSet did not roll after the check passed")
	}
}

// A refusal stands for the generation it was reached at. Mirrored Secret and
// ConfigMap content is outside the key, so a spec change that leaves the key
// alone is checked again.
func TestAgent_RefusalIsCheckedAgainWhenTheSpecChanges(t *testing.T) {
	e := newAgentEnv(t)
	a := e.running(withHomeNet("10.0.0.0/8"))
	e.withChecker(real)

	e.level(a, "debug")
	e.reconcile(a)
	first := e.onlyCheckJob()
	e.reconcile(a) // the candidate, which the pod needs
	e.ran(first, 1, "error: nope\n")
	e.reconcile(a)
	st := a.Status.ConfigCheck
	if st == nil || st.Result != synapsev1alpha1.ConfigCheckFailed || st.Generation != a.Generation {
		t.Fatalf("status.configCheck is %+v at generation %d", st, a.Generation)
	}

	// Same generation: no second run.
	e.reconcile(a)
	if job := e.onlyCheckJob(); job.UID != first.UID {
		t.Fatal("a refusal was checked again without a change")
	}

	e.edit(a, func(s *synapsev1alpha1.SynapseAgentSpec) { s.IDS.HomeNet = []string{"10.0.0.0/8", "192.0.2.0/24"} })
	e.reconcile(a)
	again := e.onlyCheckJob()
	if again.UID == first.UID {
		t.Fatal("a spec change after a refusal was not checked again")
	}
	e.dropPods()
	e.reconcile(a) // the candidate, which the pod needs
	e.ran(again, 0, "")
	e.reconcile(a)

	if !strings.Contains(e.config(), "192.0.2.0/24") {
		t.Error("the config was not released after the new check passed")
	}
	wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
	if st := a.Status.ConfigCheck; st == nil || st.Result != synapsev1alpha1.ConfigCheckPassed || st.Generation != a.Generation {
		t.Errorf("status.configCheck is %+v at generation %d", st, a.Generation)
	}
}

func TestAgent_RecheckMountsItsOwnCandidate(t *testing.T) {
	e := newAgentEnv(t)
	e.withChecker(real)
	a := e.running(withHomeNet("10.0.0.0/8"))

	e.level(a, "debug")
	e.reconcile(a)
	first := e.onlyCheckJob()
	e.reconcile(a) // the candidate is created once the Job has a UID
	e.ran(first, 1, "error: nope\n")
	e.reconcile(a)

	// envtest has no garbage collector: the first candidate stays, as it
	// does for a moment on a cluster.
	e.edit(a, func(s *synapsev1alpha1.SynapseAgentSpec) { s.IDS.HomeNet = []string{"192.0.2.0/24"} })
	e.reconcile(a)
	e.dropPods()
	again := e.onlyCheckJob()
	e.reconcile(a)
	if again.Name == first.Name {
		t.Fatalf("the re-check reuses the name %s", again.Name)
	}
	var mounted string
	for _, v := range again.Spec.Template.Spec.Volumes {
		if v.Name == "config" && v.Secret != nil {
			mounted = v.Secret.SecretName
		}
	}
	var candidate corev1.Secret
	if !e.get(mounted, &candidate) {
		t.Fatalf("the re-check mounts %q, which does not exist", mounted)
	}
	cfg := string(candidate.Data[agentConfigKey])
	if !strings.Contains(cfg, "192.0.2.0/24") || strings.Contains(cfg, "10.0.0.0/8") {
		t.Errorf("the re-check mounts the old candidate:\n%s", cfg)
	}
	if !metav1.IsControlledBy(&candidate, &again) {
		t.Errorf("the candidate is owned by %+v", candidate.OwnerReferences)
	}
}

func TestAgent_CandidateOfAnotherOwnerIsNotUsed(t *testing.T) {
	foreign := func(name, ns string, owner []metav1.OwnerReference, owned string) *corev1.Secret {
		meta := metav1.ObjectMeta{Name: name, Namespace: ns, OwnerReferences: owner}
		if owned != "" {
			meta.Labels = map[string]string{proxyPartLabel: proxyPartCheck, checkForLabel: owned}
		}
		return &corev1.Secret{ObjectMeta: meta, Data: map[string][]byte{agentConfigKey: []byte("foreign")}}
	}
	setup := func(t *testing.T) (*agentEnv, *synapsev1alpha1.SynapseAgent, batchv1.Job) {
		e := newAgentEnv(t)
		e.withChecker(real)
		a := e.agent(withHomeNet("10.0.0.0/8"))
		e.reconcile(a)
		return e, a, e.onlyCheckJob()
	}

	t.Run("left by an older Job of this agent", func(t *testing.T) {
		e, a, job := setup(t)
		old := []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: job.Name, UID: "old-uid", Controller: kptr.To(true)}}
		stale := foreign(job.Name, e.ns, old, a.Name)
		if err := e.k8s.Create(e.ctx, stale); err != nil {
			t.Fatal(err)
		}
		e.reconcile(a)
		var got corev1.Secret
		if !e.get(job.Name, &got) || got.UID != stale.UID {
			t.Fatal("the stale candidate was not left to the garbage collector")
		}
		collectGarbage(t, e.k8s, e.ns)
		e.reconcile(a)
		got = corev1.Secret{}
		if !e.get(job.Name, &got) {
			t.Fatal("no candidate after the old one went")
		}
		if strings.Contains(string(got.Data[agentConfigKey]), "foreign") || !metav1.IsControlledBy(&got, &job) {
			t.Errorf("the stale candidate was kept: %+v", got.OwnerReferences)
		}
	})
	t.Run("not ours", func(t *testing.T) {
		e, a, job := setup(t)
		if err := e.k8s.Create(e.ctx, foreign(job.Name, e.ns, nil, "")); err != nil {
			t.Fatal(err)
		}
		e.reconcile(a)
		e.reconcile(a)
		var got corev1.Secret
		if !e.get(job.Name, &got) || string(got.Data[agentConfigKey]) != "foreign" {
			t.Error("a Secret that is not a candidate was changed or deleted")
		}
	})
}

// A hot field is outside the key: the Job of the first generation is reused
// for the second. A refusal that Job gave is about the data it was made
// with, not about the generation the agent is at now.
func TestAgent_VerdictIsStampedWithTheGenerationItSaw(t *testing.T) {
	e := newAgentEnv(t)
	a := e.running(withHomeNet("192.0.2.0/24"))
	e.withChecker(real)

	e.level(a, "debug")
	e.reconcile(a)
	job := e.onlyCheckJob()
	e.reconcile(a) // the candidate, built from this generation
	seen := a.Generation

	e.edit(a, func(s *synapsev1alpha1.SynapseAgentSpec) { s.IDS.HomeNet = []string{"10.0.0.0/8"} })
	e.reconcile(a)
	if a.Generation == seen {
		t.Fatal("the edit did not change the generation")
	}
	if got := e.onlyCheckJob(); got.UID != job.UID {
		t.Fatal("a hot edit replaced the Job")
	}

	e.ran(job, 1, "error: bad home net\n")
	e.reconcile(a)
	if st := a.Status.ConfigCheck; st == nil || st.Result != synapsev1alpha1.ConfigCheckFailed || st.Generation != seen {
		t.Fatalf("status.configCheck is %+v, want a refusal at generation %d", st, seen)
	}

	e.reconcile(a)
	again := e.onlyCheckJob()
	if again.UID == job.UID {
		t.Fatal("the refusal of an older generation was not checked again")
	}
	e.reconcile(a) // its candidate
	e.dropPods()
	e.ran(again, 0, "")
	e.reconcile(a)
	if !strings.Contains(e.config(), "10.0.0.0/8") {
		t.Error("the fixed config was not released")
	}
	if st := a.Status.ConfigCheck; st == nil || st.Result != synapsev1alpha1.ConfigCheckPassed || st.Generation != a.Generation {
		t.Errorf("status.configCheck is %+v at generation %d", st, a.Generation)
	}
}

// The retry of a Required check makes a Job of the same name. Its pod must
// not give a verdict on the candidate of the Job it replaced.
func TestAgent_RetryDoesNotReadTheOldCandidate(t *testing.T) {
	e := newAgentEnv(t)
	a := e.running(withHomeNet("10.0.0.0/8"), e.checkPolicy(synapsev1alpha1.ConfigCheckRequired))
	now := real
	e.withChecker(func() time.Time { return now() })

	e.level(a, "debug")
	e.reconcile(a)
	old := e.onlyCheckJob()
	e.reconcile(a)
	e.ran(old, 2, "usage: synapse")
	e.reconcile(a)

	now = func() time.Time { return time.Now().Add(checkNotRunRetry + time.Minute) }
	e.dropPods()
	e.reconcile(a)
	job := e.onlyCheckJob()
	if job.UID == old.UID {
		t.Fatal("no retry")
	}
	// The garbage collector has not removed the old candidate yet, and the
	// pod ran on it.
	e.ran(job, 0, "")
	e.reconcile(a)
	if st := a.Status.ConfigCheck; st != nil && st.Result == synapsev1alpha1.ConfigCheckPassed {
		t.Errorf("the retry passed on the candidate of the Job it replaced: %+v", st)
	}
	if strings.Contains(e.config(), "level: debug") {
		t.Error("the config was applied on that verdict")
	}
}

// The volume is not optional: a pod starts on any Secret of that name.
func TestAgent_ForeignCandidateGivesNoVerdict(t *testing.T) {
	cases := map[string]func(job batchv1.Job) metav1.ObjectMeta{
		"not owned": func(job batchv1.Job) metav1.ObjectMeta {
			return metav1.ObjectMeta{Name: job.Name, Namespace: job.Namespace}
		},
		"owned by the Job, other content": func(job batchv1.Job) metav1.ObjectMeta {
			return metav1.ObjectMeta{Name: job.Name, Namespace: job.Namespace, OwnerReferences: []metav1.OwnerReference{
				*metav1.NewControllerRef(&job, batchv1.SchemeGroupVersion.WithKind("Job"))}}
		},
	}
	for name, meta := range cases {
		t.Run(name, func(t *testing.T) {
			e := newAgentEnv(t)
			a := e.running(withHomeNet("10.0.0.0/8"), e.checkPolicy(synapsev1alpha1.ConfigCheckRequired))
			e.withChecker(real)
			e.level(a, "debug")
			e.reconcile(a)
			job := e.onlyCheckJob()
			if err := e.k8s.Create(e.ctx, &corev1.Secret{ObjectMeta: meta(job), Data: map[string][]byte{agentConfigKey: []byte("foreign")}}); err != nil {
				t.Fatal(err)
			}
			e.reconcile(a)
			e.ran(job, 0, "")
			e.reconcile(a)

			if st := a.Status.ConfigCheck; st != nil && st.Result == synapsev1alpha1.ConfigCheckPassed {
				t.Errorf("a foreign candidate gave a pass: %+v", st)
			}
			if strings.Contains(e.config(), "level: debug") {
				t.Error("the config was applied on that verdict")
			}
			var got corev1.Secret
			if !e.get(job.Name, &got) || string(got.Data[agentConfigKey]) != "foreign" {
				t.Error("the foreign Secret was changed")
			}
		})
	}
}

// The candidate is made on the pass after the Job, from that pass's data. A
// hot edit in between must not leave a Job whose hash says otherwise.
func TestAgent_HotEditBeforeTheCandidateIsCheckedOnTheNewData(t *testing.T) {
	e := newAgentEnv(t)
	a := e.running(withHomeNet("10.0.0.0/8"))
	e.withChecker(real)

	e.level(a, "debug")
	e.reconcile(a)
	first := e.onlyCheckJob()
	e.edit(a, func(s *synapsev1alpha1.SynapseAgentSpec) { s.IDS.HomeNet = []string{"192.0.2.0/24"} })
	e.reconcile(a)
	e.reconcile(a) // the candidate
	job := e.onlyCheckJob()
	if job.UID == first.UID {
		t.Fatal("the Job was kept although its candidate would differ from what it was made with")
	}
	e.ran(job, 0, "")
	e.reconcile(a)

	st := a.Status.ConfigCheck
	if st == nil || st.Result != synapsev1alpha1.ConfigCheckPassed {
		t.Fatalf("status.configCheck is %+v, want a pass", st)
	}
	if !strings.Contains(e.config(), "192.0.2.0/24") || !strings.Contains(e.config(), "level: debug") {
		t.Errorf("the checked config was not released:\n%s", e.config())
	}
}
