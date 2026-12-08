package controllers

import (
	"context"
	"errors"
	"k8s.io/apimachinery/pkg/types"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kptr "k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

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

// podsGo plays the garbage collector: the agent's pods are gone.
func (e *agentEnv) podsGo() {
	e.t.Helper()
	var pods corev1.PodList
	if err := e.k8s.List(e.ctx, &pods, client.InNamespace(e.ns), client.MatchingLabels{agentLabel: e.name}); err != nil {
		e.t.Fatal(err)
	}
	for i := range pods.Items {
		if err := e.k8s.Delete(e.ctx, &pods.Items[i], client.GracePeriodSeconds(0)); err != nil {
			e.t.Fatal(err)
		}
	}
}

// deleteAndLetPodsGo is a delete whose pods go after the first pass.
func (e *agentEnv) deleteAndLetPodsGo(a *synapsev1alpha1.SynapseAgent) ctrl.Result {
	e.t.Helper()
	e.deleteAgent(a)
	e.reconcile(nil)
	e.podsGo()
	return e.reconcile(nil)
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
		ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: job.Name + "-pod", Labels: map[string]string{jobNameLabel: job.Name, jobControllerUIDLabel: string(job.UID)}},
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
	res := e.deleteAndLetPodsGo(a)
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
		if len(job.OwnerReferences) != 0 {
			t.Errorf("Job %s is owned by %+v: a foreground delete of the agent would remove it before it ran", job.Name, job.OwnerReferences)
		}
		if job.Spec.TTLSecondsAfterFinished == nil {
			t.Errorf("Job %s has no TTL: nothing removes it when the operator does not", job.Name)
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
			e.deleteAndLetPodsGo(a)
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

// What the cleanup pod removes is what the DaemonSet's pods write: the
// directory the Job mounts, joined with its argument, is the directory the
// DaemonSet mounts.
func TestAgentCleanup_DefaultDirIsWhatTheDaemonSetMounts(t *testing.T) {
	for name, hostPath := range map[string]string{"default": "", "custom path": "/var/lib/edge/baseline"} {
		t.Run(name, func(t *testing.T) {
			e := newCleanupEnv(t)
			a := e.running(withAPIKey, baselineOpts(true, true, hostPath))
			var mounted string
			for _, v := range e.daemonSet().Spec.Template.Spec.Volumes {
				if v.Name == agentBaselineVolume {
					mounted = v.HostPath.Path
				}
			}
			e.agentPod("agent-a", "node-a")
			e.deleteAndLetPodsGo(a)
			jobs := e.cleanupJobs()
			if len(jobs) != 1 {
				t.Fatalf("%d Jobs", len(jobs))
			}
			pod := jobs[0].Spec.Template.Spec
			removes := path.Join(pod.Volumes[0].HostPath.Path, pod.Containers[0].Args[2])
			if hostPath == "" {
				// The agent's own directory goes.
				if removes != mounted {
					t.Errorf("the DaemonSet mounts %q, the cleanup removes %q", mounted, removes)
				}
			} else if want := path.Join(mounted, "edge-baseline.bin"); removes != want {
				t.Errorf("the DaemonSet writes %q, the cleanup removes %q", want, removes)
			}
		})
	}
}

func TestAgentCleanup_FinalizerGoesWhenEveryNodeIsDone(t *testing.T) {
	e := newCleanupEnv(t)
	a := e.running(withAPIKey, withCleanup)
	e.agentPod("agent-a", "node-a")
	e.agentPod("agent-b", "node-b")
	e.deleteAndLetPodsGo(a)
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
	if n := len(e.cleanupJobs()); n != 0 {
		t.Errorf("%d cleanup Jobs left after the verdict", n)
	}
}

func TestAgentCleanup_ADeadNodeIsSkippedAfterTheTimeout(t *testing.T) {
	e := newCleanupEnv(t)
	a := e.running(withAPIKey, withCleanup, func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.EastWest.Baseline.CleanupTimeoutSeconds = kptr.To(int64(60))
	})
	e.agentPod("agent-a", "node-alive")
	e.agentPod("agent-b", "node-dead")
	e.deleteAndLetPodsGo(a)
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
	e.deleteAndLetPodsGo(a)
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

func (e *agentEnv) daemonSetGone() bool {
	e.t.Helper()
	return !e.get(e.name, &appsv1.DaemonSet{})
}

// The agent's pods write the file again as they stop. No Job runs while one
// stands, and the nodes are remembered once they are gone.
func TestAgentCleanup_NoJobWhileAnAgentPodStands(t *testing.T) {
	e := newCleanupEnv(t)
	a := e.running(withAPIKey, withCleanup)
	e.agentPod("agent-a", "node-a")
	e.agentPod("agent-b", "node-b")
	e.deleteAgent(a)
	res := e.reconcile(nil)
	if res.RequeueAfter <= 0 {
		t.Error("the delete is not polled while the pods stop")
	}
	if !e.daemonSetGone() {
		t.Error("the DaemonSet is not deleted: its pods keep writing the file")
	}
	if n := len(e.cleanupJobs()); n != 0 {
		t.Fatalf("%d Jobs while agent pods stand", n)
	}
	var held synapsev1alpha1.SynapseAgent
	if err := e.k8s.Get(e.ctx, e.key(), &held); err != nil {
		t.Fatal(err)
	}
	if got := held.Annotations[agentCleanupNodesAnnotation]; got != "node-a,node-b" {
		t.Errorf("recorded nodes = %q, want node-a,node-b", got)
	}
	e.reconcile(nil)
	if n := len(e.cleanupJobs()); n != 0 {
		t.Fatalf("%d Jobs on the second pass, pods still stand", n)
	}

	e.podsGo()
	e.reconcile(nil)
	var nodes []string
	for _, job := range e.cleanupJobs() {
		nodes = append(nodes, job.Spec.Template.Spec.NodeName)
	}
	slices.Sort(nodes)
	if !slices.Equal(nodes, []string{"node-a", "node-b"}) {
		t.Errorf("Jobs for %v once the pods are gone, want the recorded nodes", nodes)
	}
}

func TestAgentCleanup_PodsThatNeverStopAreSkippedAfterTheTimeout(t *testing.T) {
	e := newCleanupEnv(t)
	a := e.running(withAPIKey, withCleanup, func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.EastWest.Baseline.CleanupTimeoutSeconds = kptr.To(int64(60))
	})
	e.agentPod("agent-a", "node-a")
	e.deleteAgent(a)
	e.reconcile(nil)
	e.events()
	now := time.Now().Add(61 * time.Second)
	e.agents.Now = func() time.Time { return now }
	e.reconcile(nil)
	if !e.gone() {
		t.Fatal("the delete hangs on a pod that does not stop")
	}
	if ev := e.events(); !strings.Contains(ev, "Warning "+ReasonBaselineCleanupSkipped) || !strings.Contains(ev, "node-a") {
		t.Errorf("events:\n%s", ev)
	}
	if n := len(e.cleanupJobs()); n != 0 {
		t.Errorf("%d Jobs made beside a running agent pod", n)
	}
}

// failJobs makes every Job create fail with err; everything else is real.
func (e *agentEnv) failJobs(f interceptor.Funcs) client.Client {
	e.t.Helper()
	wc, err := client.NewWithWatch(apiServer(e.t), client.Options{Scheme: proxyTestScheme(e.t)})
	if err != nil {
		e.t.Fatal(err)
	}
	return interceptor.NewClient(wc, f)
}

func failingJobs(err error) interceptor.Funcs {
	return interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
		if _, ok := obj.(*batchv1.Job); ok {
			return err
		}
		return c.Create(ctx, obj, opts...)
	}}
}

func TestAgentCleanup_AJobThatIsRefusedDoesNotHoldTheDelete(t *testing.T) {
	e := newCleanupEnv(t)
	a := e.running(withAPIKey, withCleanup)
	e.agentPod("agent-a", "node-a")
	e.agents.Client = e.failJobs(failingJobs(
		apierrors.NewForbidden(schema.GroupResource{Group: "batch", Resource: "jobs"}, "x", errors.New("no"))))
	e.deleteAndLetPodsGo(a)
	if !e.gone() {
		t.Fatal("a refused Job holds the delete: retrying cannot help")
	}
	if ev := e.events(); !strings.Contains(ev, "Warning "+ReasonBaselineCleanupSkipped) || !strings.Contains(ev, "node-a") {
		t.Errorf("events:\n%s", ev)
	}
}

func TestAgentCleanup_AFailingCreateIsBoundedByTheTimeout(t *testing.T) {
	e := newCleanupEnv(t)
	a := e.running(withAPIKey, withCleanup)
	e.agentPod("agent-a", "node-a")
	e.agents.Client = e.failJobs(failingJobs(apierrors.NewInternalError(errors.New("boom"))))
	res := e.deleteAndLetPodsGo(a)
	if e.gone() {
		t.Fatal("released at once on an error that may pass")
	}
	if res.RequeueAfter <= 0 {
		t.Error("an error that may pass is not retried")
	}
	e.events()
	now := time.Now().Add(301 * time.Second)
	e.agents.Now = func() time.Time { return now }
	e.reconcile(nil)
	if !e.gone() {
		t.Fatal("the delete hangs on an error that does not pass")
	}
	if ev := e.events(); !strings.Contains(ev, "Warning "+ReasonBaselineCleanupSkipped) || !strings.Contains(ev, "node-a") {
		t.Errorf("events:\n%s", ev)
	}
}

func TestAgentCleanup_ATerminatingNamespaceDoesNotHoldTheDelete(t *testing.T) {
	e := newCleanupEnv(t)
	a := e.running(withAPIKey, withCleanup)
	e.agentPod("agent-a", "node-a")
	if err := e.k8s.Delete(e.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: e.ns}}); err != nil {
		t.Fatal(err)
	}
	e.deleteAndLetPodsGo(a)
	if !e.gone() {
		t.Fatal("the namespace's own delete is held by the agent")
	}
	if ev := e.events(); !strings.Contains(ev, "Warning "+ReasonBaselineCleanupSkipped) {
		t.Errorf("events:\n%s", ev)
	}
}

func (e *agentEnv) podGone(name string) {
	e.t.Helper()
	if err := e.k8s.Delete(e.ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: name}}, client.GracePeriodSeconds(0)); err != nil {
		e.t.Fatal(err)
	}
}

// A DaemonSet of the agent's name that the agent does not control is not the
// operator's to delete. Its pods count as pods that stand.
func TestAgentCleanup_ADaemonSetTheAgentDoesNotControlIsLeftAlone(t *testing.T) {
	e := newCleanupEnv(t)
	a := e.running(withAPIKey, withCleanup)
	if err := e.k8s.Delete(e.ctx, e.daemonSet()); err != nil {
		t.Fatal(err)
	}
	labels := agentSelector(a)
	foreign := &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: e.name},
		Spec: appsv1.DaemonSetSpec{
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "x", Image: "example.test/x:1"}}},
			},
		},
	}
	e.create(foreign)
	e.agentPod("agent-a", "node-a")
	e.deleteAgent(a)
	e.reconcile(nil)
	e.reconcile(nil)
	var still appsv1.DaemonSet
	if !e.get(e.name, &still) || still.UID != foreign.UID || still.DeletionTimestamp != nil {
		t.Fatal("a DaemonSet the agent does not control was deleted")
	}
	if n := len(e.cleanupJobs()); n != 0 {
		t.Errorf("%d Jobs beside a pod that stands", n)
	}
}

func TestAgentCleanup_OurDaemonSetIsDeletedByUID(t *testing.T) {
	e := newCleanupEnv(t)
	a := e.running(withAPIKey, withCleanup)
	uid := e.daemonSet().UID
	var got *types.UID
	e.agents.Client = e.failJobs(interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
		if _, ok := obj.(*appsv1.DaemonSet); ok {
			var o client.DeleteOptions
			o.ApplyOptions(opts)
			if o.Preconditions != nil {
				got = o.Preconditions.UID
			}
		}
		return c.Delete(ctx, obj, opts...)
	}})
	e.agentPod("agent-a", "node-a")
	e.deleteAgent(a)
	e.reconcile(nil)
	if got == nil || *got != uid {
		t.Errorf("DaemonSet deleted with precondition %v, want UID %s", got, uid)
	}
	if e.get(e.name, &appsv1.DaemonSet{}) {
		t.Error("the agent's own DaemonSet was not deleted")
	}
}

// One pod that does not stop holds back its own node, not the others.
func TestAgentCleanup_AStuckPodHoldsOnlyItsNode(t *testing.T) {
	e := newCleanupEnv(t)
	a := e.running(withAPIKey, withCleanup)
	e.agentPod("agent-a", "node-a")
	e.agentPod("agent-b", "node-b")
	e.deleteAgent(a)
	e.reconcile(nil)
	e.podGone("agent-b")
	e.reconcile(nil)
	jobs := e.cleanupJobs()
	if len(jobs) != 1 || jobs[0].Spec.Template.Spec.NodeName != "node-b" {
		t.Fatalf("Jobs = %d, want one, for node-b", len(jobs))
	}
	e.kubelet(&jobs[0], 0)
	e.events()
	now := time.Now().Add(301 * time.Second)
	e.agents.Now = func() time.Time { return now }
	e.reconcile(nil)
	if !e.gone() {
		t.Fatal("the delete hangs on the stuck pod")
	}
	ev := e.events()
	if !strings.Contains(ev, "Warning "+ReasonBaselineCleanupSkipped) || !strings.Contains(ev, "node-a") || strings.Contains(ev, "node-b (") {
		t.Errorf("events:\n%s", ev)
	}
}

// A Job of an older agent of the same name is not this agent's answer.
func TestAgentCleanup_AJobOfAnOlderAgentIsReplaced(t *testing.T) {
	e := newCleanupEnv(t)
	a := e.running(withAPIKey, withCleanup)
	e.agentPod("agent-a", "node-a")
	stale := buildCleanupJob(a, "node-a", testCleanupImage)
	stale.Labels[cleanupUIDLabel] = "an-older-agent"
	e.create(stale)
	e.kubelet(stale, 0)
	e.deleteAgent(a)
	e.reconcile(nil)
	e.podsGo()
	e.reconcile(nil)
	if e.gone() {
		t.Fatal("the answer of an older agent's Job released the delete")
	}
	if ev := e.events(); strings.Contains(ev, ReasonBaselineRemoved) {
		t.Errorf("events:\n%s", ev)
	}
	jobs := e.cleanupJobs()
	if len(jobs) != 1 || jobs[0].UID == stale.UID || jobs[0].Labels[cleanupUIDLabel] != string(a.UID) {
		t.Fatalf("the older Job was not replaced by one of this agent: %d Jobs", len(jobs))
	}
}

// What is left pending when the delete gives up does not run later.
func TestAgentCleanup_PendingJobsAreDroppedWhenTheDeleteGivesUp(t *testing.T) {
	e := newCleanupEnv(t)
	a := e.running(withAPIKey, withCleanup)
	e.agentPod("agent-a", "node-a")
	e.deleteAndLetPodsGo(a)
	if len(e.cleanupJobs()) != 1 {
		t.Fatal("no Job")
	}
	now := time.Now().Add(301 * time.Second)
	e.agents.Now = func() time.Time { return now }
	e.reconcile(nil)
	if !e.gone() {
		t.Fatal("not released")
	}
	if n := len(e.cleanupJobs()); n != 0 {
		t.Errorf("%d pending Jobs left to run after the delete gave up", n)
	}
}
