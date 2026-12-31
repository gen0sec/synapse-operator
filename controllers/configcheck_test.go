package controllers

import (
	"slices"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	kptr "k8s.io/utils/ptr"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

const testConfigSecret = "edge-config-0123456789"

func proxyOf(in checkInput) *synapsev1alpha1.SynapseProxy {
	return in.Owner.(*synapsev1alpha1.SynapseProxy)
}

func testCheckInput() checkInput {
	p := proxyForConfig()
	p.Namespace = "apps"
	p.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "registry"}}
	p.Spec.NodeSelector = map[string]string{"pool": "edge"}
	p.Spec.Tolerations = []corev1.Toleration{{Key: "edge", Operator: corev1.TolerationOpExists}}
	p.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
			MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "zone", Operator: corev1.NodeSelectorOpIn, Values: []string{"a"}}},
		}}},
	}}
	return proxyCheckInput(p, testConfigSecret, "0123456789abcdef", "k-secret", "", nil)
}

func volume(t *testing.T, pod corev1.PodSpec, name string) corev1.Volume {
	t.Helper()
	for _, v := range pod.Volumes {
		if v.Name == name {
			return v
		}
	}
	t.Fatalf("no volume %q in %+v", name, pod.Volumes)
	return corev1.Volume{}
}

func TestCheckJob_Pod(t *testing.T) {
	in := testCheckInput()
	job, companion := buildCheckJob(in)
	stub := companion.(*corev1.ConfigMap)
	pod := job.Spec.Template.Spec

	if want := "edge-chk-" + in.Key()[:8]; job.Name != want || stub.Name != want {
		t.Errorf("names are %q and %q, want %q", job.Name, stub.Name, want)
	}
	if job.Namespace != "apps" || stub.Namespace != "apps" {
		t.Errorf("namespaces are %q and %q", job.Namespace, stub.Namespace)
	}
	if len(job.OwnerReferences) != 1 || job.OwnerReferences[0].Name != "edge" || kptr.Deref(job.OwnerReferences[0].Controller, false) != true {
		t.Errorf("the Job is not controlled by the proxy: %+v", job.OwnerReferences)
	}
	if job.Annotations[checkKeyAnnotation] != in.Key() {
		t.Errorf("the Job's key annotation is %q, want %q", job.Annotations[checkKeyAnnotation], in.Key())
	}
	if job.Labels[proxyPartLabel] != proxyPartCheck || job.Labels[checkForLabel] != "edge" {
		t.Errorf("the Job's labels are %v", job.Labels)
	}
	if kptr.Deref(job.Spec.BackoffLimit, -1) != 0 ||
		kptr.Deref(job.Spec.TTLSecondsAfterFinished, -1) != 600 ||
		kptr.Deref(job.Spec.ActiveDeadlineSeconds, -1) != 600 {
		t.Errorf("backoffLimit, ttl and deadline are %v, %v, %v",
			job.Spec.BackoffLimit, job.Spec.TTLSecondsAfterFinished, job.Spec.ActiveDeadlineSeconds)
	}
	if pod.RestartPolicy != corev1.RestartPolicyNever {
		t.Errorf("restartPolicy is %q", pod.RestartPolicy)
	}
	if pod.HostNetwork || pod.HostPID || pod.HostIPC {
		t.Errorf("the pod uses the host's namespaces: %+v", pod)
	}
	if kptr.Deref(pod.AutomountServiceAccountToken, true) {
		t.Error("the pod gets a service account token")
	}
	for _, v := range pod.Volumes {
		if v.HostPath != nil {
			t.Errorf("volume %q is a hostPath", v.Name)
		}
	}
	if pod.SecurityContext == nil || !kptr.Deref(pod.SecurityContext.RunAsNonRoot, false) ||
		pod.SecurityContext.SeccompProfile == nil || pod.SecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Errorf("the pod's security context is %+v", pod.SecurityContext)
	}
	if pod.SecurityContext.RunAsUser == nil || *pod.SecurityContext.RunAsUser == 0 {
		t.Errorf("the pod runs as %v, which a runAsNonRoot pod needs to name", pod.SecurityContext.RunAsUser)
	}

	if len(pod.Containers) != 1 || len(pod.InitContainers) != 0 {
		t.Fatalf("containers are %d and %d init", len(pod.Containers), len(pod.InitContainers))
	}
	c := pod.Containers[0]
	if c.Image != in.Image {
		t.Errorf("the image is %q, want the workload's %q", c.Image, in.Image)
	}
	if got, want := strings.Join(c.Args, " "), "--config /etc/synapse/config/config.yaml --check-config"; got != want {
		t.Errorf("args are %q, want %q", got, want)
	}
	if sc := c.SecurityContext; sc == nil || kptr.Deref(sc.Privileged, false) ||
		kptr.Deref(sc.AllowPrivilegeEscalation, true) || !kptr.Deref(sc.ReadOnlyRootFilesystem, false) ||
		!kptr.Deref(sc.RunAsNonRoot, false) || sc.Capabilities == nil ||
		len(sc.Capabilities.Add) != 0 || len(sc.Capabilities.Drop) != 1 || sc.Capabilities.Drop[0] != "ALL" ||
		sc.SeccompProfile == nil || sc.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Errorf("the container's security context is %+v", sc)
	}
	if c.TerminationMessagePolicy != corev1.TerminationMessageFallbackToLogsOnError {
		t.Errorf("terminationMessagePolicy is %q", c.TerminationMessagePolicy)
	}
	if !envEqual(c.Env, synapseEnv()) {
		t.Errorf("env is %+v, want the workload's", c.Env)
	}

	// Nothing the workload holds beyond its config: no certificates, no
	// sticky key, no data directory.
	if len(pod.Volumes) != 2 || len(c.VolumeMounts) != 2 {
		t.Fatalf("volumes are %+v", pod.Volumes)
	}
	if got := volume(t, pod, "config").Secret; got == nil || got.SecretName != testConfigSecret {
		t.Errorf("the config volume is %+v, want Secret %q", got, testConfigSecret)
	}
	if got := volume(t, pod, "upstreams").ConfigMap; got == nil || got.Name != stub.Name {
		t.Errorf("the upstreams volume is %+v, want ConfigMap %q", got, stub.Name)
	}
	mounts := map[string]string{}
	for _, m := range c.VolumeMounts {
		if !m.ReadOnly || m.SubPath != "" {
			t.Errorf("mount %+v is not a read-only whole directory", m)
		}
		mounts[m.Name] = m.MountPath
	}
	if mounts["config"] != proxyConfigDir || mounts["upstreams"] != "/etc/synapse/upstreams" {
		t.Errorf("mounts are %v", mounts)
	}

	if _, ok := stub.Data[UpstreamsKey]; !ok || len(stub.Data) != 1 {
		t.Errorf("the stub routes file is %v", stub.Data)
	}
	if want := renderUpstreamsV2(newRenderModel()); stub.Data[UpstreamsKey] != want {
		t.Errorf("the stub routes file is not the writer's output for an empty model:\n%s", stub.Data[UpstreamsKey])
	}
	if stub.Labels[proxyPartLabel] != proxyPartCheck {
		t.Errorf("the stub's labels are %v", stub.Labels)
	}

	// Scheduling is the workload's own.
	if pod.NodeSelector["pool"] != "edge" || len(pod.Tolerations) != 1 || pod.Tolerations[0].Key != "edge" ||
		pod.Affinity == nil || pod.Affinity.NodeAffinity == nil {
		t.Errorf("scheduling was not copied: %+v", pod)
	}
	if len(pod.ImagePullSecrets) != 1 || pod.ImagePullSecrets[0].Name != "registry" {
		t.Errorf("imagePullSecrets are %+v", pod.ImagePullSecrets)
	}
}

func envEqual(a, b []corev1.EnvVar) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name || a[i].Value != b[i].Value ||
			(a[i].ValueFrom == nil) != (b[i].ValueFrom == nil) ||
			(a[i].ValueFrom != nil && a[i].ValueFrom.FieldRef.FieldPath != b[i].ValueFrom.FieldRef.FieldPath) {
			return false
		}
	}
	return true
}

func TestCheckJob_NameFitsAndFollowsTheKey(t *testing.T) {
	in := testCheckInput()
	in.Owner.SetName(strings.Repeat("p", 63))
	job, companion := buildCheckJob(in)
	stub := companion.(*corev1.ConfigMap)
	if len(job.Name) > 63 || !strings.HasSuffix(job.Name, "-chk-"+in.Key()[:8]) || stub.Name != job.Name {
		t.Errorf("name %q (%d)", job.Name, len(job.Name))
	}

	same, _ := buildCheckJob(testCheckInput())
	other := testCheckInput()
	other.ConfigHash = "fedcba9876543210"
	changedConfig, _ := buildCheckJob(other)
	other = testCheckInput()
	other.Image = "example.test/synapse:2.0.0"
	changedImage, _ := buildCheckJob(other)
	first, _ := buildCheckJob(testCheckInput())
	if first.Name != same.Name || first.Name == changedConfig.Name || first.Name == changedImage.Name {
		t.Errorf("names %q, %q, %q, %q: the key is not (image, config hash)", first.Name, same.Name, changedConfig.Name, changedImage.Name)
	}
}

// The Deployment's selector is the proxy label: a check pod it matched would
// be counted, restarted and served to by the proxy it only tests.
func TestCheckJob_DoesNotMatchTheWorkloadSelector(t *testing.T) {
	in := testCheckInput()
	job, companion := buildCheckJob(in)
	stub := companion.(*corev1.ConfigMap)
	selector := labels.SelectorFromSet(proxySelector(proxyOf(in)))
	deploy := buildProxyDeployment(proxyOf(in), testConfigSecret)
	workload, err := metav1.LabelSelectorAsSelector(deploy.Spec.Selector)
	if err != nil {
		t.Fatal(err)
	}
	for what, set := range map[string]map[string]string{
		"the Job":      job.Labels,
		"the Job pods": job.Spec.Template.Labels,
		"the stub":     stub.Labels,
	} {
		if selector.Matches(labels.Set(set)) || workload.Matches(labels.Set(set)) {
			t.Errorf("%s carries labels the workload selects: %v", what, set)
		}
		if _, ok := set[proxyLabel]; ok {
			t.Errorf("%s has the %s label: %v", what, proxyLabel, set)
		}
	}
	if job.Spec.Selector != nil && len(job.Spec.Selector.MatchLabels) > 0 && workload.Matches(labels.Set(job.Spec.Selector.MatchLabels)) {
		t.Errorf("the Job's own selector matches the workload")
	}
	for _, svcSel := range []map[string]string{proxySelector(proxyOf(in))} {
		if labels.SelectorFromSet(svcSel).Matches(labels.Set(job.Spec.Template.Labels)) {
			t.Error("the proxy's Service would select the check pod")
		}
	}
}

func TestCheckKey_IsNotSplicedAcrossFields(t *testing.T) {
	a, b := testCheckInput(), testCheckInput()
	a.Image, a.ConfigHash = "img", "xhash"
	b.Image, b.ConfigHash = "imgx", "hash"
	if a.Key() == b.Key() {
		t.Error("two different (image, hash) pairs share a key")
	}
}

func podExit(job *batchv1.Job, code int32, message string) corev1.Pod {
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: job.Name + "-x", Namespace: job.Namespace, Labels: map[string]string{jobNameLabel: job.Name}},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
			Name:  "synapse",
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: code, Message: message}},
		}}},
	}
}

func podWaiting(job *batchv1.Job, reason string) corev1.Pod {
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: job.Name + "-x", Namespace: job.Namespace, Labels: map[string]string{jobNameLabel: job.Name}},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
			Name:  "synapse",
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason}},
		}}},
	}
}

func TestCheckVerdict(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	job := func(age time.Duration, conditions ...batchv1.JobCondition) *batchv1.Job {
		return &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "edge-chk-1", Namespace: "apps", CreationTimestamp: metav1.NewTime(now.Add(-age))},
			Status:     batchv1.JobStatus{Conditions: conditions},
		}
	}
	complete := batchv1.JobCondition{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}
	failed := batchv1.JobCondition{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: "DeadlineExceeded"}
	j := job(time.Second)
	pulled := job(30*time.Second, failed)
	pulled.Annotations = map[string]string{checkPullAnnotation: "ImagePullBackOff"}

	for _, tc := range []struct {
		name string
		job  *batchv1.Job
		pods []corev1.Pod
		want checkState
		in   string // a substring of the message
	}{
		{"the Job completed", job(5*time.Second, complete), nil, checkPassed, ""},
		{"the pod exited 0", j, []corev1.Pod{podExit(j, 0, "")}, checkPassed, ""},
		{"exit 1 is a refusal", j, []corev1.Pod{podExit(j, 1, "warning: x\nerror: routes: bad\n")}, checkFailed, "error: routes: bad"},
		{"exit 1 without a message", j, []corev1.Pod{podExit(j, 1, "")}, checkFailed, "exited 1"},
		{"exit 2 is an image without the flag", j, []corev1.Pod{podExit(j, 2, "usage: synapse")}, checkNotRun, "exit code 2"},
		{"killed", j, []corev1.Pod{podExit(j, 137, "")}, checkNotRun, "exit code 137"},
		{"no pod yet", job(5 * time.Second), nil, checkPending, ""},
		{"pod waiting to start", j, []corev1.Pod{podWaiting(j, "ContainerCreating")}, checkPending, ""},
		{"no verdict in 120 s", job(121 * time.Second), []corev1.Pod{podWaiting(j, "ContainerCreating")}, checkNotRun, "120"},
		{"no verdict at all in 120 s", job(121 * time.Second), nil, checkNotRun, "120"},
		{"just inside 120 s", job(119 * time.Second), nil, checkPending, ""},
		{"image pull backoff", j, []corev1.Pod{podWaiting(j, "ImagePullBackOff")}, checkImagePull, "ImagePullBackOff"},
		{"image pull error", j, []corev1.Pod{podWaiting(j, "ErrImagePull")}, checkImagePull, "ErrImagePull"},
		{"image pull is held even past 120 s", job(300 * time.Second), []corev1.Pod{podWaiting(j, "ImagePullBackOff")}, checkImagePull, ""},
		{"the Job failed with no pod verdict", job(30*time.Second, failed), nil, checkNotRun, "DeadlineExceeded"},
		{"the Job failed after a pull failure, its pod gone", pulled, nil, checkImagePull, "ImagePullBackOff"},
		{"a refusal outranks a recorded pull failure", pulled, []corev1.Pod{podExit(j, 1, "error: bad")}, checkFailed, "error: bad"},
		{"a refusal outranks a failed Job", job(30*time.Second, failed), []corev1.Pod{podExit(j, 1, "error: bad")}, checkFailed, "error: bad"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := checkVerdict(tc.job, tc.pods, now, "k-secret")
			if got.State != tc.want {
				t.Fatalf("state is %v (%q), want %v", got.State, got.Message, tc.want)
			}
			if !strings.Contains(got.Message, tc.in) {
				t.Errorf("message %q lacks %q", got.Message, tc.in)
			}
		})
	}
}

func TestCheckMessage_RedactsTheAPIKey(t *testing.T) {
	raw := "error: platform: bad key k-secret-123 for https://x?key=k-secret-123\nerror: again k-secret-123\n"
	got := checkMessage(raw, "k-secret-123")
	if strings.Contains(got, "k-secret-123") {
		t.Errorf("the key is in %q", got)
	}
	if !strings.Contains(got, "error: platform: bad key") {
		t.Errorf("the rest of the line is gone: %q", got)
	}
	// A key cut by the cap must not survive as a prefix either.
	long := strings.Repeat("e", 1010) + "k-secret-123"
	if got := checkMessage("error: "+long, "k-secret-123"); strings.Contains(got, "k-secret") || strings.Contains(got, "k-sec") && !strings.Contains(got, "[redacted]") {
		t.Errorf("a cut key leaks: ...%q", got[len(got)-30:])
	}
	if got := checkMessage("error: nothing secret", ""); !strings.Contains(got, "nothing secret") {
		t.Errorf("an empty key must redact nothing: %q", got)
	}
}

// A value inside another, or running into another, leaves nothing of either.
func TestCheckMessage_RedactsOverlappingValues(t *testing.T) {
	for _, tc := range []struct {
		name, raw, want string
		values          []string
	}{
		{"one inside another", "error: got Bearer abcdef", "error: got [redacted]", []string{"abc", "Bearer abcdef"}},
		{"two that run into each other", "error: got abcdef!", "error: got [redacted]!", []string{"abcd", "cdef"}},
		{"one that runs into itself", "error: got ababa!", "error: got [redacted]!", []string{"aba"}},
		{"two side by side", "error: got abcxyz", "error: got [redacted][redacted]", []string{"xyz", "abc"}},
	} {
		reversed := slices.Clone(tc.values)
		slices.Reverse(reversed)
		for _, values := range [][]string{tc.values, reversed} {
			if got := checkMessage(tc.raw, values...); got != tc.want {
				t.Errorf("%s, %q: got %q, want %q", tc.name, values, got, tc.want)
			}
		}
	}
}

func TestCheckMessage_KeepsErrorLinesAndCaps(t *testing.T) {
	raw := "warning: security_rules.yaml missing\ninfo: starting\n  error: first\nERROR: not ours\nerror: second\n"
	if got, want := checkMessage(raw, ""), "error: first\nerror: second"; got != want {
		t.Errorf("message is %q, want %q", got, want)
	}
	if got := checkMessage("warning: only\n", ""); got != "" {
		t.Errorf("a message with no error lines is %q, want empty", got)
	}
	long := "error: " + strings.Repeat("é", 2000)
	got := checkMessage(long, "")
	if len(got) > 1024 {
		t.Errorf("message is %d bytes, want at most 1024", len(got))
	}
	if !strings.HasPrefix(got, "error: é") || strings.ContainsRune(got, '�') {
		t.Errorf("the cap cut a character: %q", got[len(got)-4:])
	}
}

func TestCheckJob_PodAsRoot(t *testing.T) {
	in := testCheckInput()
	in.RunAsRoot = true
	job, _ := buildCheckJob(in)
	pod := job.Spec.Template.Spec
	psc := pod.SecurityContext
	if psc == nil || kptr.Deref(psc.RunAsUser, -1) != 0 || kptr.Deref(psc.RunAsGroup, -1) != 0 || kptr.Deref(psc.RunAsNonRoot, true) {
		t.Errorf("the pod's security context is %+v, want root", psc)
	}
	c := pod.Containers[0].SecurityContext
	if kptr.Deref(c.RunAsNonRoot, true) || len(c.Capabilities.Drop) != 1 || c.Capabilities.Drop[0] != "ALL" || len(c.Capabilities.Add) != 0 ||
		kptr.Deref(c.AllowPrivilegeEscalation, true) || !kptr.Deref(c.ReadOnlyRootFilesystem, false) {
		t.Errorf("the container's security context is %+v", c)
	}
}

var checkPullSecretChange = func(in *checkInput) {
	in.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "other-registry"}}
}

func imagePullJob(e *jobCheckerEnv) {
	e.t.Helper()
	e.check()
	e.pod(e.job(), corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}})
	if res := e.check(); res.State != checkImagePull {
		e.t.Fatalf("verdict is %v, want image pull", res.State)
	}
}

func expectReplaced(e *jobCheckerEnv, old *batchv1.Job) {
	e.t.Helper()
	if res := e.check(); res.State != checkPending {
		e.t.Fatalf("verdict is %v, want pending", res.State)
	}
	job := e.job()
	if job.UID == old.UID {
		e.t.Fatal("the Job was kept")
	}
	want, _ := buildCheckJob(e.in)
	got := job.Spec.Template.Spec
	if !equality.Semantic.DeepEqual(got.ImagePullSecrets, want.Spec.Template.Spec.ImagePullSecrets) ||
		!equality.Semantic.DeepEqual(got.NodeSelector, want.Spec.Template.Spec.NodeSelector) ||
		!equality.Semantic.DeepEqual(got.Tolerations, want.Spec.Template.Spec.Tolerations) ||
		!equality.Semantic.DeepEqual(got.Affinity, want.Spec.Template.Spec.Affinity) {
		e.t.Errorf("the new Job does not have the new pod inputs: %+v", got)
	}
}

func TestJobChecker_PendingJobFollowsItsPodInputs(t *testing.T) {
	for name, change := range map[string]func(*checkInput){
		"pull secrets":  checkPullSecretChange,
		"node selector": func(in *checkInput) { in.NodeSelector = map[string]string{"pool": "core"} },
		"tolerations":   func(in *checkInput) { in.Tolerations = nil },
		"affinity":      func(in *checkInput) { in.Affinity = nil },
	} {
		t.Run(name, func(t *testing.T) {
			e := newJobCheckerEnv(t)
			e.check()
			old := e.job()
			change(&e.in)
			expectReplaced(e, old)
		})
	}
}

func TestJobChecker_ImagePullJobFollowsItsPodInputs(t *testing.T) {
	for name, deadline := range map[string]bool{"before the deadline": false, "after the deadline": true} {
		t.Run(name, func(t *testing.T) {
			e := newJobCheckerEnv(t)
			imagePullJob(e)
			old := e.job()
			if deadline {
				e.dropPods()
				old.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: "DeadlineExceeded"}}
				if err := e.c.Status().Update(e.ctx, old); err != nil {
					t.Fatal(err)
				}
				e.now = e.now.Add(11 * time.Minute)
			}
			checkPullSecretChange(&e.in)
			expectReplaced(e, old)
		})
	}
}

func TestJobChecker_AVerdictOutlivesAChangeOfPodInputs(t *testing.T) {
	for want, code := range map[checkState]int32{checkPassed: 0, checkFailed: 1} {
		t.Run(want.String(), func(t *testing.T) {
			e := newJobCheckerEnv(t)
			e.check()
			e.check() // the candidate
			old := e.job()
			e.pod(old, corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: code}})

			checkPullSecretChange(&e.in)
			if res := e.check(); res.State != want {
				t.Fatalf("verdict is %v, want %v", res.State, want)
			}
			if e.job().UID != old.UID {
				t.Error("the Job was replaced")
			}
		})
	}
}

func TestJobChecker_PendingJobWithTheSameInputsStays(t *testing.T) {
	e := newJobCheckerEnv(t)
	e.check()
	old := e.job()
	for range 2 {
		if res := e.check(); res.State != checkPending {
			t.Fatalf("verdict is %v, want pending", res.State)
		}
	}
	if e.job().UID != old.UID {
		t.Error("the Job was replaced")
	}
}

func TestJobChecker_PendingJobWithoutAPodHashIsReplacedOnce(t *testing.T) {
	e := newJobCheckerEnv(t)
	old := e.plant(func(j *batchv1.Job) { delete(j.Annotations, checkPodAnnotation) })
	expectReplaced(e, old)
	replaced := e.job()
	e.check()
	if e.job().UID != replaced.UID {
		t.Error("the Job was replaced again")
	}
}

func TestJobChecker_AnUnfinishedNotRunJobFollowsItsPodInputs(t *testing.T) {
	for name, tc := range map[string]struct {
		annotated, change, replaced bool
	}{
		"changed inputs": {annotated: true, change: true, replaced: true},
		"no pod hash":    {replaced: true},
		"same inputs":    {annotated: true},
	} {
		t.Run(name, func(t *testing.T) {
			e := newJobCheckerEnv(t)
			old := e.plant(func(j *batchv1.Job) {
				if !tc.annotated {
					delete(j.Annotations, checkPodAnnotation)
				}
			})
			e.pod(old, corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}})
			e.now = e.now.Add(checkPatience + time.Second)
			if tc.change {
				checkPullSecretChange(&e.in)
			}
			if tc.replaced {
				expectReplaced(e, old)
				return
			}
			if res := e.check(); res.State != checkNotRun {
				t.Fatalf("verdict is %v, want not run", res.State)
			}
			if e.job().UID != old.UID {
				t.Error("the Job was replaced")
			}
		})
	}
}

func TestJobChecker_AFinishedNotRunJobOutlivesAChangeOfPodInputs(t *testing.T) {
	for name, finish := range map[string]func(*jobCheckerEnv, *batchv1.Job){
		"the container ended": func(e *jobCheckerEnv, job *batchv1.Job) {
			e.pod(job, corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 2}})
		},
		"the Job failed": func(e *jobCheckerEnv, job *batchv1.Job) {
			job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: "DeadlineExceeded"}}
			if err := e.c.Status().Update(e.ctx, job); err != nil {
				e.t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := newJobCheckerEnv(t)
			e.check()
			old := e.job()
			finish(e, old)
			e.now = e.now.Add(checkPatience + time.Second)
			checkPullSecretChange(&e.in)
			if res := e.check(); res.State != checkNotRun {
				t.Fatalf("verdict is %v, want not run", res.State)
			}
			if e.job().UID != old.UID {
				t.Error("the Job was replaced")
			}
		})
	}
}
