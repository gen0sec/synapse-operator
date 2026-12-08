package controllers

import (
	"slices"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kptr "k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

const testCleanupImage = "example.test/busybox:1.0@sha256:0000000000000000000000000000000000000000000000000000000000000000"

func baselineOpts(enabled, removeOnDelete bool, hostPath string) func(*synapsev1alpha1.SynapseAgentSpec) {
	return func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.EastWest = &synapsev1alpha1.AgentEastWestSpec{Baseline: &synapsev1alpha1.EdgeBaselineSpec{
			Enabled: enabled, RemoveOnDelete: removeOnDelete, HostPath: hostPath,
		}}
	}
}

func withCleanup(s *synapsev1alpha1.SynapseAgentSpec) { baselineOpts(true, true, "")(s) }

func hasFinalizer(a *synapsev1alpha1.SynapseAgent) bool {
	return slices.Contains(a.Finalizers, agentCleanupFinalizer)
}

// cleanupEnv is an agent env where the cleanup image is set.
func newCleanupEnv(t *testing.T) *agentEnv {
	t.Helper()
	e := newAgentEnv(t)
	e.agents.CleanupImage = testCleanupImage
	e.apiKey("k-1")
	return e
}

// agentPod plays the DaemonSet controller: a pod of the agent on a node.
func (e *agentEnv) agentPod(name, node string) {
	e.t.Helper()
	e.create(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: name, Labels: agentSelector(&synapsev1alpha1.SynapseAgent{ObjectMeta: metav1.ObjectMeta{Name: e.name}})},
		Spec:       corev1.PodSpec{NodeName: node, Containers: []corev1.Container{{Name: "synapse", Image: "example.test/synapse:1.0.0"}}},
	})
}

func (e *agentEnv) cleanupJobs() []batchv1.Job {
	e.t.Helper()
	var jobs batchv1.JobList
	if err := e.k8s.List(e.ctx, &jobs, client.InNamespace(e.ns), client.MatchingLabels{proxyPartLabel: proxyPartCleanup}); err != nil {
		e.t.Fatal(err)
	}
	return jobs.Items
}

// kubelet plays the node for the cleanup pod of a Job: it ran, with exit code.
func (e *agentEnv) kubelet(job *batchv1.Job, exit int32) {
	e.t.Helper()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: job.Name + "-pod", Labels: map[string]string{jobNameLabel: job.Name}},
		Spec:       corev1.PodSpec{NodeName: job.Spec.Template.Spec.NodeName, Containers: []corev1.Container{{Name: "cleanup", Image: testCleanupImage}}},
	}
	e.create(pod)
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "cleanup", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: exit}}}}
	if err := e.k8s.Status().Update(e.ctx, pod); err != nil {
		e.t.Fatal(err)
	}
}

func (e *agentEnv) gone() bool {
	e.t.Helper()
	err := e.k8s.Get(e.ctx, e.key(), &synapsev1alpha1.SynapseAgent{})
	if apierrors.IsNotFound(err) {
		return true
	}
	if err != nil {
		e.t.Fatal(err)
	}
	return false
}

func (e *agentEnv) deleteAgent(a *synapsev1alpha1.SynapseAgent) {
	e.t.Helper()
	if err := e.k8s.Delete(e.ctx, a); err != nil {
		e.t.Fatal(err)
	}
}

func TestAgentCleanup_FinalizerOnlyWithTheOptIn(t *testing.T) {
	for name, tc := range map[string]struct {
		mutate func(*synapsev1alpha1.SynapseAgentSpec)
		want   bool
	}{
		"no baseline":              {func(*synapsev1alpha1.SynapseAgentSpec) {}, false},
		"baseline, no opt-in":      {baselineOpts(true, false, ""), false},
		"opt-in, baseline off":     {baselineOpts(false, true, ""), false},
		"baseline with the opt-in": {withCleanup, true},
	} {
		t.Run(name, func(t *testing.T) {
			e := newCleanupEnv(t)
			a := e.running(withAPIKey, tc.mutate)
			if got := hasFinalizer(a); got != tc.want {
				t.Errorf("finalizers = %v, want the cleanup finalizer: %v", a.Finalizers, tc.want)
			}
		})
	}
}

func TestAgentCleanup_TurningTheOptInOffRemovesTheFinalizer(t *testing.T) {
	e := newCleanupEnv(t)
	a := e.running(withAPIKey, withCleanup)
	if !hasFinalizer(a) {
		t.Fatal("no finalizer with the opt-in on")
	}
	e.edit(a, baselineOpts(true, false, ""))
	e.reconcile(a)
	if hasFinalizer(a) {
		t.Errorf("finalizers = %v after the opt-in went off", a.Finalizers)
	}
	e.deleteAgent(a)
	if !e.gone() {
		t.Error("the agent is held by something after the opt-in went off")
	}
}

func TestAgentCleanup_OnePodPerNodeHardened(t *testing.T) {
	e := newCleanupEnv(t)
	a := e.running(withAPIKey, withCleanup, func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "regcred"}}
	})
	e.agentPod("agent-a", "node-a")
	e.agentPod("agent-b", "node-b")
	e.agentPod("agent-c", "node-a")
	e.deleteAgent(a)
	res := e.reconcile(nil)
	if res.RequeueAfter <= 0 {
		t.Error("the delete is not polled while the nodes work")
	}
	if e.gone() {
		t.Fatal("the agent is gone before any node removed its file")
	}

	jobs := e.cleanupJobs()
	if len(jobs) != 2 {
		t.Fatalf("%d cleanup Jobs, want one per node", len(jobs))
	}
	var nodes []string
	for _, job := range jobs {
		pod := job.Spec.Template.Spec
		nodes = append(nodes, pod.NodeName)
		if !metav1.IsControlledBy(&job, a) {
			t.Errorf("Job %s is not controlled by the agent", job.Name)
		}
		if _, ok := job.Spec.Template.Labels[agentLabel]; ok {
			t.Error("the cleanup pod carries the agent's selector label")
		}
		if got := job.Labels[proxyPartLabel]; got != proxyPartCleanup {
			t.Errorf("part label = %q", got)
		}
		if len(pod.Containers) != 1 {
			t.Fatalf("%d containers", len(pod.Containers))
		}
		c := pod.Containers[0]
		if c.Image != testCleanupImage {
			t.Errorf("image = %q, want the operator's cleanup image", c.Image)
		}
		if got, want := c.Command, []string{"rm"}; !slices.Equal(got, want) {
			t.Errorf("command = %q, want %q", got, want)
		}
		if got, want := c.Args, []string{"-rf", "--", e.ns + "/" + e.name}; !slices.Equal(got, want) {
			t.Errorf("args = %q, want %q", got, want)
		}
		if c.WorkingDir != "/baseline" {
			t.Errorf("workingDir = %q", c.WorkingDir)
		}
		sc := c.SecurityContext
		if sc == nil || sc.Privileged == nil || *sc.Privileged || sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation ||
			sc.ReadOnlyRootFilesystem == nil || !*sc.ReadOnlyRootFilesystem || sc.RunAsUser == nil || *sc.RunAsUser != 0 ||
			sc.Capabilities == nil || !slices.Equal(sc.Capabilities.Drop, []corev1.Capability{"ALL"}) || len(sc.Capabilities.Add) != 0 {
			t.Errorf("container security context = %+v", sc)
		}
		if pod.AutomountServiceAccountToken == nil || *pod.AutomountServiceAccountToken {
			t.Error("the pod gets a service account token")
		}
		if pod.RestartPolicy != corev1.RestartPolicyNever {
			t.Errorf("restartPolicy = %q", pod.RestartPolicy)
		}
		if !slices.Equal(pod.ImagePullSecrets, []corev1.LocalObjectReference{{Name: "regcred"}}) {
			t.Errorf("imagePullSecrets = %+v, want the agent's", pod.ImagePullSecrets)
		}
		if pod.HostNetwork || pod.HostPID || pod.HostIPC {
			t.Error("the pod shares a host namespace")
		}
		if len(pod.Volumes) != 1 || pod.Volumes[0].HostPath == nil || pod.Volumes[0].HostPath.Path != "/var/lib/synapse-operator/agents" {
			t.Errorf("volumes = %+v", pod.Volumes)
		}
		if len(c.VolumeMounts) != 1 || c.VolumeMounts[0].MountPath != "/baseline" || c.VolumeMounts[0].Name != pod.Volumes[0].Name {
			t.Errorf("mounts = %+v", c.VolumeMounts)
		}
	}
	slices.Sort(nodes)
	if !slices.Equal(nodes, []string{"node-a", "node-b"}) {
		t.Errorf("Jobs for nodes %v, want node-a and node-b once each", nodes)
	}

	// Another pass makes no more Jobs.
	e.reconcile(nil)
	if n := len(e.cleanupJobs()); n != 2 {
		t.Errorf("%d Jobs after a second pass", n)
	}
}

func TestAgentCleanup_PathIsTheDefaultOrTheValidatedHostPath(t *testing.T) {
	for name, tc := range map[string]struct {
		hostPath  string
		wantMount string
		wantArgs  []string
	}{
		"default":     {"", "/var/lib/synapse-operator/agents", []string{"-rf", "--", "NS/NAME"}},
		"custom path": {"/var/lib/edge/baseline", "/var/lib/edge/baseline", []string{"-f", "--", "edge-baseline.bin"}},
	} {
		t.Run(name, func(t *testing.T) {
			e := newCleanupEnv(t)
			a := e.running(withAPIKey, baselineOpts(true, true, tc.hostPath))
			e.agentPod("agent-a", "node-a")
			e.deleteAgent(a)
			e.reconcile(nil)
			jobs := e.cleanupJobs()
			if len(jobs) != 1 {
				t.Fatalf("%d Jobs", len(jobs))
			}
			pod := jobs[0].Spec.Template.Spec
			if got := pod.Volumes[0].HostPath.Path; got != tc.wantMount {
				t.Errorf("mounted %q, want %q", got, tc.wantMount)
			}
			want := make([]string, len(tc.wantArgs))
			for i, a := range tc.wantArgs {
				want[i] = strings.NewReplacer("NS", e.ns, "NAME", e.name).Replace(a)
			}
			if got := pod.Containers[0].Args; !slices.Equal(got, want) {
				t.Errorf("args = %q, want %q", got, want)
			}
			if got := pod.Containers[0].Command; !slices.Equal(got, []string{"rm"}) {
				t.Errorf("command = %q", got)
			}
		})
	}
}

// The path of the default and the path of the DaemonSet's mount are one.
func TestAgentCleanup_DefaultDirIsWhatTheDaemonSetMounts(t *testing.T) {
	e := newCleanupEnv(t)
	a := e.running(withAPIKey, withCleanup)
	var mounted string
	for _, v := range e.daemonSet().Spec.Template.Spec.Volumes {
		if v.Name == agentBaselineVolume {
			mounted = v.HostPath.Path
		}
	}
	if want := agentBaselineHostDir(a); mounted != want {
		t.Errorf("the DaemonSet mounts %q, the cleanup works on %q", mounted, want)
	}
	if !strings.HasPrefix(mounted, agentBaselineRoot+"/") {
		t.Errorf("default dir %q is not under %s", mounted, agentBaselineRoot)
	}
}

func TestAgentCleanup_FinalizerGoesWhenEveryNodeIsDone(t *testing.T) {
	e := newCleanupEnv(t)
	a := e.running(withAPIKey, withCleanup)
	e.agentPod("agent-a", "node-a")
	e.agentPod("agent-b", "node-b")
	e.deleteAgent(a)
	e.reconcile(nil)
	jobs := e.cleanupJobs()
	if len(jobs) != 2 {
		t.Fatalf("%d cleanup Jobs, want 2", len(jobs))
	}
	e.kubelet(&jobs[0], 0)
	e.reconcile(nil)
	if e.gone() {
		t.Fatal("the agent went with one node still working")
	}
	e.kubelet(&jobs[1], 0)
	e.reconcile(nil)
	if !e.gone() {
		t.Fatal("the agent is held after every node removed its file")
	}
	if ev := e.events(); !strings.Contains(ev, ReasonBaselineRemoved) || strings.Contains(ev, "Warning") {
		t.Errorf("events:\n%s", ev)
	}
}

func TestAgentCleanup_ADeadNodeIsSkippedAfterTheTimeout(t *testing.T) {
	e := newCleanupEnv(t)
	a := e.running(withAPIKey, withCleanup, func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.EastWest.Baseline.CleanupTimeoutSeconds = kptr.To(int64(60))
	})
	e.agentPod("agent-a", "node-alive")
	e.agentPod("agent-b", "node-dead")
	e.deleteAgent(a)
	e.reconcile(nil)
	for _, job := range e.cleanupJobs() {
		if job.Spec.Template.Spec.NodeName == "node-alive" {
			e.kubelet(&job, 0)
		}
	}
	e.events()

	now := time.Now().Add(50 * time.Second)
	e.agents.Now = func() time.Time { return now }
	res := e.reconcile(nil)
	if e.gone() {
		t.Fatal("the agent was released before the timeout")
	}
	if res.RequeueAfter <= 0 || res.RequeueAfter > 11*time.Second {
		t.Errorf("RequeueAfter = %v, want a poll that does not pass the timeout", res.RequeueAfter)
	}

	now = time.Now().Add(61 * time.Second)
	e.reconcile(nil)
	if !e.gone() {
		t.Fatal("the delete hangs on a dead node")
	}
	ev := e.events()
	if !strings.Contains(ev, "Warning "+ReasonBaselineCleanupSkipped) || !strings.Contains(ev, "node-dead") || strings.Contains(ev, "node-alive") {
		t.Errorf("want one warning naming only node-dead, got:\n%s", ev)
	}
}

func TestAgentCleanup_AFailedRemovalIsReportedAndDoesNotHold(t *testing.T) {
	e := newCleanupEnv(t)
	a := e.running(withAPIKey, withCleanup)
	e.agentPod("agent-a", "node-a")
	e.deleteAgent(a)
	e.reconcile(nil)
	jobs := e.cleanupJobs()
	e.kubelet(&jobs[0], 1)
	e.reconcile(nil)
	if !e.gone() {
		t.Fatal("a failed removal holds the delete")
	}
	if ev := e.events(); !strings.Contains(ev, "Warning "+ReasonBaselineCleanupSkipped) || !strings.Contains(ev, "node-a") {
		t.Errorf("events:\n%s", ev)
	}
}

func TestAgentCleanup_NoPodsNothingToDo(t *testing.T) {
	e := newCleanupEnv(t)
	a := e.running(withAPIKey, withCleanup)
	e.deleteAgent(a)
	e.reconcile(nil)
	if !e.gone() {
		t.Error("an agent that ran nowhere holds its delete")
	}
	if n := len(e.cleanupJobs()); n != 0 {
		t.Errorf("%d Jobs for no node", n)
	}
}

func TestAgentCleanup_WithoutJobsTheFinalizerIsReleased(t *testing.T) {
	e := newCleanupEnv(t)
	a := e.running(withAPIKey, withCleanup)
	if !hasFinalizer(a) {
		t.Fatal("no finalizer")
	}
	e.agentPod("agent-a", "node-a")
	e.agents.NoJobs = true
	e.deleteAgent(a)
	e.reconcile(nil)
	if !e.gone() {
		t.Fatal("a delete is held by an operator that cannot run the Jobs")
	}
	if n := len(e.cleanupJobs()); n != 0 {
		t.Errorf("%d Jobs made without access to Jobs", n)
	}
	if ev := e.events(); !strings.Contains(ev, "Warning "+ReasonBaselineCleanupUnavailable) {
		t.Errorf("events:\n%s", ev)
	}
}

func TestAgentCleanup_WithoutJobsThereIsNoFinalizerToBeginWith(t *testing.T) {
	e := newCleanupEnv(t)
	e.agents.NoJobs = true
	a := e.running(withAPIKey, withCleanup)
	if hasFinalizer(a) {
		t.Error("a finalizer that nothing can release")
	}
	if ev := e.events(); !strings.Contains(ev, "Warning "+ReasonBaselineCleanupUnavailable) {
		t.Errorf("no warning that the file will stay:\n%s", ev)
	}
}
