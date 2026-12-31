//go:build e2e

package e2e

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

const (
	checkForLabel       = "synapse.gen0sec.com/check-for"
	reasonCheckFailed   = "CheckConfigFailed"
	reasonChangeRefused = "RoutesChangeRefused"
	reasonCheckNotRun   = "CheckConfigNotRun"
	reasonCheckPending  = "CheckPending"
	reasonCheckPull     = "CheckImageNotPulled"
)

// startCheckedProxy makes the namespaces and a proxy of the given spec, with
// no Ingress: the check is about the proxy's configuration alone.
func (c *cluster) startCheckedProxy(t *testing.T, change func(*synapsev1alpha1.SynapseProxySpec)) {
	t.Helper()
	eventually(t, soon, "the operator is available", c.operatorAvailable)
	c.clear(t)
	c.create(t, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: proxyNamespace}})
	p := &synapsev1alpha1.SynapseProxy{
		ObjectMeta: metav1.ObjectMeta{Namespace: proxyKey.Namespace, Name: proxyKey.Name},
		Spec: synapsev1alpha1.SynapseProxySpec{
			Image:     c.synapseImage,
			Listeners: []synapsev1alpha1.Listener{{Name: "http", Port: 80, Protocol: "HTTP"}},
		},
	}
	if change != nil {
		change(&p.Spec)
	}
	c.create(t, p)
}

// checkJobs are the check Jobs of the proxy.
func (c *cluster) checkJobs() ([]batchv1.Job, error) {
	var list batchv1.JobList
	err := c.k8s.List(c.ctx, &list, client.InNamespace(proxyNamespace), client.MatchingLabels{checkForLabel: proxyKey.Name})
	return list.Items, err
}

func (c *cluster) checkJobsNow(t *testing.T) []batchv1.Job {
	t.Helper()
	jobs, err := c.checkJobs()
	if err != nil {
		t.Fatal(err)
	}
	return jobs
}

// checkPod is the pod of a check Job.
func (c *cluster) checkPod(t *testing.T, job string) corev1.Pod {
	t.Helper()
	var pods corev1.PodList
	if err := c.k8s.List(c.ctx, &pods, client.InNamespace(proxyNamespace), client.MatchingLabels{"job-name": job}); err != nil {
		t.Fatal(err)
	}
	if len(pods.Items) != 1 {
		t.Fatalf("the check Job %s has %d pods, want 1", job, len(pods.Items))
	}
	return pods.Items[0]
}

// verdict is status.configCheck.result, "" when there is none.
func (c *cluster) verdict() (synapsev1alpha1.ConfigCheckResult, error) {
	p, err := c.getProxy()
	if err != nil || p.Status.ConfigCheck == nil {
		return "", err
	}
	return p.Status.ConfigCheck.Result, nil
}

// condition is the proxy's condition of the type, nil when it has none.
func (c *cluster) condition(typ string) (*metav1.Condition, error) {
	p, err := c.getProxy()
	if err != nil {
		return nil, err
	}
	return meta.FindStatusCondition(p.Status.Conditions, typ), nil
}

// hasCondition reports "" when the condition has the status and reason, at
// the proxy's current generation.
func (c *cluster) hasCondition(typ string, status metav1.ConditionStatus, reason string) (string, *metav1.Condition) {
	p, err := c.getProxy()
	if err != nil {
		return err.Error(), nil
	}
	cond := meta.FindStatusCondition(p.Status.Conditions, typ)
	switch {
	case cond == nil:
		return "no " + typ + " condition", nil
	case cond.ObservedGeneration != p.Generation:
		return typ + " is of an earlier spec", nil
	case cond.Status != status || cond.Reason != reason:
		return fmt.Sprintf("%s is %s/%s: %s", typ, cond.Status, cond.Reason, cond.Message), nil
	}
	return "", cond
}

// warnedFor reports "" when the proxy has a Warning event of the reason.
func (c *cluster) warnedFor(reason string) string {
	var events corev1.EventList
	if err := c.k8s.List(c.ctx, &events, client.InNamespace(proxyNamespace)); err != nil {
		return err.Error()
	}
	for _, e := range events.Items {
		if e.InvolvedObject.Kind == "SynapseProxy" && e.InvolvedObject.Name == proxyKey.Name && e.Type == corev1.EventTypeWarning && e.Reason == reason {
			return ""
		}
	}
	return "no Warning event " + reason
}

func rawConfig(raw string) func(*synapsev1alpha1.SynapseProxySpec) {
	return func(s *synapsev1alpha1.SynapseProxySpec) {
		s.Config = &runtime.RawExtension{Raw: []byte(raw)}
	}
}

// A proxy with nothing set is checked, passes, and is applied. The check pod
// is as hard as the plan says. The time from the Job's creation to the
// verdict is logged for each run.
func TestConfigCheckDefaultProxyPasses(t *testing.T) {
	c := newCluster(t)
	c.startCheckedProxy(t, nil)
	eventually(t, afterASync, "the proxy becomes ready", c.ready)

	p := c.proxy(t)
	if p.Status.ConfigCheck == nil || p.Status.ConfigCheck.Result != synapsev1alpha1.ConfigCheckPassed {
		t.Fatalf("status.configCheck is %+v, want Passed", p.Status.ConfigCheck)
	}
	if cond, err := c.condition(conditionConfigValid); err != nil || cond == nil || cond.Status != metav1.ConditionTrue {
		t.Errorf("ConfigValid is %+v (%v), want True", cond, err)
	}
	if p.Status.ReadyReplicas != 1 || configSecret(c.deployment(t)) == "" {
		t.Errorf("the proxy has %d ready replicas and config Secret %q", p.Status.ReadyReplicas, configSecret(c.deployment(t)))
	}

	jobs := c.checkJobsNow(t)
	if len(jobs) != 1 {
		t.Fatalf("the proxy has %d check Jobs, want 1", len(jobs))
	}
	job := jobs[0]
	if job.Status.Succeeded != 1 {
		t.Errorf("the check Job succeeded %d times, want 1", job.Status.Succeeded)
	}
	c.checkHardening(t, job)
}

// checkHardening is the check pod as the cluster stores it.
func (c *cluster) checkHardening(t *testing.T, job batchv1.Job) {
	t.Helper()
	pod := c.checkPod(t, job.Name)
	spec := pod.Spec
	if got := spec.Containers[0].Image; got != c.synapseImage {
		t.Errorf("the check runs %s, want the proxy's image %s", got, c.synapseImage)
	}
	if !slices.Contains(spec.Containers[0].Args, "--check-config") {
		t.Errorf("the check's args are %v, want --check-config", spec.Containers[0].Args)
	}
	sc := spec.Containers[0].SecurityContext
	switch {
	case sc == nil || sc.ReadOnlyRootFilesystem == nil || !*sc.ReadOnlyRootFilesystem:
		t.Errorf("the check's root filesystem is not read-only: %+v", sc)
	case sc.Capabilities == nil || !slices.Equal(sc.Capabilities.Drop, []corev1.Capability{"ALL"}) || len(sc.Capabilities.Add) != 0:
		t.Errorf("the check's capabilities are %+v, want drop ALL and nothing added", sc.Capabilities)
	case sc.Privileged == nil || *sc.Privileged, sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation:
		t.Errorf("the check is privileged or may escalate: %+v", sc)
	}
	psc := spec.SecurityContext
	switch {
	case psc == nil || psc.RunAsNonRoot == nil || !*psc.RunAsNonRoot || psc.RunAsUser == nil || *psc.RunAsUser == 0:
		t.Errorf("the check may run as root: %+v", psc)
	case psc.SeccompProfile == nil || psc.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault:
		t.Errorf("the check's seccomp profile is %+v, want RuntimeDefault", psc.SeccompProfile)
	}
	if spec.AutomountServiceAccountToken == nil || *spec.AutomountServiceAccountToken {
		t.Errorf("the check pod mounts a service account token")
	}
	if spec.HostNetwork || spec.HostPID || spec.HostIPC {
		t.Errorf("the check pod uses the host's namespaces")
	}
	for _, v := range spec.Volumes {
		if v.HostPath != nil {
			t.Errorf("the check pod mounts the host path %s", v.HostPath.Path)
		}
		if strings.HasPrefix(v.Name, "kube-api-access") {
			t.Errorf("the check pod holds a service account token volume %s", v.Name)
		}
	}
	if job.Spec.BackoffLimit == nil || *job.Spec.BackoffLimit != 0 || job.Spec.TTLSecondsAfterFinished == nil || *job.Spec.TTLSecondsAfterFinished != 600 {
		t.Errorf("the check Job's backoffLimit and TTL are %v and %v, want 0 and 600", job.Spec.BackoffLimit, job.Spec.TTLSecondsAfterFinished)
	}
	selector, err := metav1.LabelSelectorAsSelector(c.deployment(t).Spec.Selector)
	if err != nil {
		t.Fatal(err)
	}
	if selector.Matches(labels.Set(pod.Labels)) {
		t.Errorf("the check pod's labels %v match the Deployment's selector", pod.Labels)
	}
}

func logLevel(level string) func(*synapsev1alpha1.SynapseProxySpec) {
	return func(s *synapsev1alpha1.SynapseProxySpec) { s.Logging = &synapsev1alpha1.LoggingSpec{Level: level} }
}

// refused is a config the operator lets through and Synapse 0.8.9 refuses.
var refused = rawConfig(`{"ids":{"enforce_block":"maybe"}}`)

// setSpec changes the proxy's spec as a user would.
func (c *cluster) setSpec(t *testing.T, change func(*synapsev1alpha1.SynapseProxySpec)) {
	t.Helper()
	c.edit(t, change)
}

// stays reports "" when the proxy still runs the config Secret and the pods
// it ran before, and the Deployment still has the image.
func (c *cluster) stays(secret string, pods []types.UID, image string) string {
	d, err := c.getDeployment()
	if err != nil {
		return err.Error()
	}
	if now := configSecret(d); now != secret {
		return fmt.Sprintf("the Deployment mounts %s, want %s", now, secret)
	}
	if got := d.Spec.Template.Spec.Containers[0].Image; got != image {
		return fmt.Sprintf("the Deployment runs %s, want %s", got, image)
	}
	now, err := c.listPods(true)
	if err != nil {
		return err.Error()
	}
	if !slices.Equal(now, pods) {
		return fmt.Sprintf("the proxy's pods are %v, want %v", now, pods)
	}
	return ""
}

// stayFor fails the test when stays gives a reason at any time in the
// window: a hold that is only seen once may be a hold that has not yet
// been undone.
func (c *cluster) stayFor(t *testing.T, window time.Duration, secret string, pods []types.UID, image string) {
	t.Helper()
	for end := time.Now().Add(window); time.Now().Before(end); time.Sleep(time.Second) {
		if reason := c.stays(secret, pods, image); reason != "" {
			t.Fatalf("a held configuration reached the running proxy: %s", reason)
		}
	}
}

// config Synapse refuses is held: the running proxy keeps its config Secret
// and its pods, the refusal carries Synapse's error line, and a fix is
// applied. 0.8.9 refuses ids.enforce_block: "maybe".
func TestConfigCheckRefusalKeepsTheRunningProxy(t *testing.T) {
	c := newCluster(t)
	c.startCheckedProxy(t, logLevel("info"))
	eventually(t, afterASync, "the proxy becomes ready", c.ready)
	d := c.deployment(t)
	secret, image, pods := configSecret(d), d.Spec.Template.Spec.Containers[0].Image, c.pods(t)
	before := c.proxy(t).Status.ConfigCheck
	if before == nil || before.Result != synapsev1alpha1.ConfigCheckPassed {
		t.Fatalf("status.configCheck is %+v, want Passed", before)
	}

	c.setSpec(t, refused)
	var cond *metav1.Condition
	eventually(t, soon, "the refusal is reported", func() string {
		var reason string
		reason, cond = c.hasCondition(conditionConfigValid, metav1.ConditionFalse, reasonCheckFailed)
		return reason
	})
	if !strings.Contains(cond.Message, "error:") || !strings.Contains(cond.Message, "enforce_block") {
		t.Errorf("the refusal says %q, want Synapse's error line about ids.enforce_block", cond.Message)
	}
	if r, err := c.verdict(); err != nil || r != synapsev1alpha1.ConfigCheckFailed {
		t.Errorf("status.configCheck.result is %q (%v), want Failed", r, err)
	}
	if reason, _ := c.hasCondition(conditionReady, metav1.ConditionFalse, reasonConfigInvalid); reason != "" {
		t.Errorf("a refused configuration leaves the proxy %s", reason)
	}
	c.stayFor(t, 20*time.Second, secret, pods, image)
	if _, err := c.secret(proxyNamespace, secret); err != nil {
		t.Errorf("the running config Secret %s is gone: %v", secret, err)
	}
	var refused *batchv1.Job
	for _, j := range c.checkJobsNow(t) {
		if j.Status.Failed > 0 {
			refused = &j
		}
	}
	if refused == nil {
		t.Fatalf("no check Job failed: %+v", c.checkJobsNow(t))
	}
	if st := c.checkPod(t, refused.Name).Status.ContainerStatuses; len(st) != 1 || st[0].State.Terminated == nil || st[0].State.Terminated.ExitCode != 1 {
		t.Errorf("the refused check's container ended %+v, want exit code 1", st)
	}

	// A fix is applied: the pods roll to a new config Secret.
	c.setSpec(t, func(s *synapsev1alpha1.SynapseProxySpec) {
		s.Config = nil
		logLevel("debug")(s)
	})
	eventually(t, afterASync, "the fixed config rolls out", func() string { return c.rolledOut(secret, pods) })
	if r, err := c.verdict(); err != nil || r != synapsev1alpha1.ConfigCheckPassed {
		t.Errorf("status.configCheck.result is %q (%v) after the fix, want Passed", r, err)
	}
	if cond, err := c.condition(conditionConfigValid); err != nil || cond == nil || cond.Status != metav1.ConditionTrue {
		t.Errorf("ConfigValid is %+v (%v) after the fix, want True", cond, err)
	}
}

// With policy Off the config is not checked: no Job is made, and a config
// Synapse refuses reaches the Deployment.
func TestConfigCheckOffRunsNoJob(t *testing.T) {
	c := newCluster(t)
	off := func(change func(*synapsev1alpha1.SynapseProxySpec)) func(*synapsev1alpha1.SynapseProxySpec) {
		return func(s *synapsev1alpha1.SynapseProxySpec) {
			change(s)
			s.ConfigCheck = &synapsev1alpha1.ConfigCheckSpec{Policy: synapsev1alpha1.ConfigCheckOff}
		}
	}
	c.startCheckedProxy(t, off(logLevel("info")))
	eventually(t, afterASync, "the proxy becomes ready", c.ready)
	secret := configSecret(c.deployment(t))
	if jobs := c.checkJobsNow(t); len(jobs) != 0 {
		t.Errorf("policy Off made %d check Jobs", len(jobs))
	}
	if cs := c.proxy(t).Status.ConfigCheck; cs != nil {
		t.Errorf("policy Off recorded %+v", cs)
	}

	c.setSpec(t, off(refused))
	eventually(t, soon, "the refused config reaches the Deployment", func() string {
		d, err := c.getDeployment()
		if err != nil {
			return err.Error()
		}
		if configSecret(d) == secret {
			return "the Deployment still mounts " + secret
		}
		return ""
	})
	if jobs := c.checkJobsNow(t); len(jobs) != 0 {
		t.Errorf("policy Off made %d check Jobs for a refused config", len(jobs))
	}
}

// A check that cannot run: the image is not Synapse and never answers, so
// the check has no verdict. Required holds the config and keeps the running
// proxy; IfPossible applies it and warns.
func TestConfigCheckCannotRun(t *testing.T) {
	for _, tc := range []struct {
		policy synapsev1alpha1.ConfigCheckPolicy
		held   bool
	}{
		{synapsev1alpha1.ConfigCheckRequired, true},
		{synapsev1alpha1.ConfigCheckIfPossible, false},
	} {
		t.Run(string(tc.policy), func(t *testing.T) {
			c := newCluster(t)
			c.startCheckedProxy(t, func(s *synapsev1alpha1.SynapseProxySpec) {
				s.ConfigCheck = &synapsev1alpha1.ConfigCheckSpec{Policy: tc.policy}
			})
			eventually(t, afterASync, "the proxy becomes ready", c.ready)
			d := c.deployment(t)
			secret, image, pods := configSecret(d), d.Spec.Template.Spec.Containers[0].Image, c.pods(t)

			// Not Synapse: it ignores --check-config and serves for ever.
			c.setSpec(t, func(s *synapsev1alpha1.SynapseProxySpec) { s.Image = c.backendImage })
			if tc.held {
				eventually(t, afterASync, "the config is held as one that could not be checked", func() string {
					reason, _ := c.hasCondition(conditionConfigValid, metav1.ConditionUnknown, reasonCheckNotRun)
					return reason
				})
				if reason, _ := c.hasCondition(conditionReady, metav1.ConditionFalse, reasonCheckNotRun); reason != "" {
					t.Errorf("a held proxy: %s", reason)
				}
				c.stayFor(t, 20*time.Second, secret, pods, image)
				return
			}
			eventually(t, afterASync, "the config is applied unchecked", func() string {
				d, err := c.getDeployment()
				if err != nil {
					return err.Error()
				}
				if got := d.Spec.Template.Spec.Containers[0].Image; got != c.backendImage {
					return "the Deployment still runs " + got
				}
				return ""
			})
			eventually(t, soon, "the Warning is raised", func() string { return c.warnedFor(reasonCheckNotRun) })
			if r, err := c.verdict(); err != nil || r != synapsev1alpha1.ConfigCheckNotRun {
				t.Errorf("status.configCheck.result is %q (%v), want NotRun", r, err)
			}
		})
	}
}

// An image that cannot be pulled holds the config under either policy: the
// proxy's own pods could not start from it either.
func TestConfigCheckImagePullHoldsBothPolicies(t *testing.T) {
	c := newCluster(t)
	c.startCheckedProxy(t, nil)
	eventually(t, afterASync, "the proxy becomes ready", c.ready)
	d := c.deployment(t)
	secret, image, pods := configSecret(d), d.Spec.Template.Spec.Containers[0].Image, c.pods(t)

	for i, policy := range []synapsev1alpha1.ConfigCheckPolicy{synapsev1alpha1.ConfigCheckIfPossible, synapsev1alpha1.ConfigCheckRequired} {
		c.setSpec(t, func(s *synapsev1alpha1.SynapseProxySpec) {
			s.Image = fmt.Sprintf("registry.invalid/synapse:missing-%d", i)
			s.ConfigCheck = &synapsev1alpha1.ConfigCheckSpec{Policy: policy}
		})
		eventually(t, afterASync, fmt.Sprintf("policy %s holds an image that cannot be pulled", policy), func() string {
			reason, _ := c.hasCondition(conditionConfigValid, metav1.ConditionUnknown, reasonCheckPull)
			return reason
		})
		c.stayFor(t, 10*time.Second, secret, pods, image)
	}
}

// A check Job without a verdict follows the pod inputs of the spec: one whose
// pod no node takes is replaced when the nodeSelector is corrected, long
// before anything else would end or retry it.
func TestCheckJobFollowsPodInputs(t *testing.T) {
	// The operator itself retries a check that gave no verdict after five
	// minutes, and the Job's deadline is ten. Only a replacement caused by the
	// edit comes within this.
	const replacedWithin = time.Minute

	c := newCluster(t)
	c.startCheckedProxy(t, func(s *synapsev1alpha1.SynapseProxySpec) {
		s.ConfigCheck = &synapsev1alpha1.ConfigCheckSpec{Policy: synapsev1alpha1.ConfigCheckRequired}
		s.NodeSelector = map[string]string{"synapse.gen0sec.com/e2e-node": "none"}
	})

	var stuck batchv1.Job
	eventually(t, soon, "the check pod waits for a node", func() string {
		jobs, err := c.checkJobs()
		if err != nil {
			return err.Error()
		}
		if len(jobs) != 1 {
			return fmt.Sprintf("the proxy has %d check Jobs, want 1", len(jobs))
		}
		stuck = jobs[0]
		var pods corev1.PodList
		if err := c.k8s.List(c.ctx, &pods, client.InNamespace(proxyNamespace), client.MatchingLabels{"job-name": stuck.Name}); err != nil {
			return err.Error()
		}
		if len(pods.Items) != 1 || pods.Items[0].Status.Phase != corev1.PodPending {
			return fmt.Sprintf("the check Job %s has no single Pending pod: %d pods", stuck.Name, len(pods.Items))
		}
		for _, cond := range pods.Items[0].Status.Conditions {
			if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse && cond.Reason == corev1.PodReasonUnschedulable {
				return ""
			}
		}
		return "the check pod is not reported as unschedulable"
	})

	corrected := map[string]string{corev1.LabelOSStable: "linux"}
	c.setSpec(t, func(s *synapsev1alpha1.SynapseProxySpec) { s.NodeSelector = corrected })

	var replaced batchv1.Job
	eventually(t, replacedWithin, "the stuck check Job is replaced", func() string {
		jobs, err := c.checkJobs()
		if err != nil {
			return err.Error()
		}
		for _, j := range jobs {
			if j.UID != stuck.UID {
				replaced = j
				return ""
			}
		}
		return fmt.Sprintf("the check Job %s of UID %s is still the only one", stuck.Name, stuck.UID)
	})
	age := replaced.CreationTimestamp.Sub(stuck.CreationTimestamp.Time)
	t.Logf("the check Job was replaced %s after it was made", age)
	if age >= 2*time.Minute {
		t.Errorf("the check Job was replaced %s after it was made, want the edit to replace it", age)
	}
	if got := replaced.Spec.Template.Spec.NodeSelector; !maps.Equal(got, corrected) {
		t.Errorf("the new check Job selects %v, want %v", got, corrected)
	}

	eventually(t, afterASync, "the check passes and the proxy becomes ready", c.ready)
	if r, err := c.verdict(); err != nil || r != synapsev1alpha1.ConfigCheckPassed {
		t.Errorf("status.configCheck.result is %q (%v), want Passed", r, err)
	}
	jobs := c.checkJobsNow(t)
	if len(jobs) != 1 || jobs[0].UID != replaced.UID || jobs[0].Status.Succeeded != 1 {
		t.Errorf("the check did not pass in the new Job %s: %+v", replaced.UID, jobs)
	}
}

// The time from a check Job's creation to its verdict, on a default proxy.
// Logged for each run: the plan does not state a cost without it.
func TestConfigCheckDuration(t *testing.T) {
	c := newCluster(t)
	c.startCheckedProxy(t, logLevel("info"))
	eventually(t, afterASync, "the proxy becomes ready", c.ready)

	var perJob []time.Duration
	var seen []time.Duration
	for i, level := range []string{"debug", "warn", "trace", "error", "info", "debug"} {
		old := c.proxy(t).Status.ConfigCheck
		start := time.Now()
		c.setSpec(t, logLevel(level))
		var got *synapsev1alpha1.ConfigCheckStatus
		for {
			p := c.proxy(t)
			if cs := p.Status.ConfigCheck; cs != nil && cs.Hash != old.Hash && cs.Result == synapsev1alpha1.ConfigCheckPassed {
				got = cs
				break
			}
			if time.Since(start) > soon {
				t.Fatalf("run %d: no verdict after %s", i, soon)
			}
			time.Sleep(100 * time.Millisecond)
		}
		verdict := time.Since(start)
		var job *batchv1.Job
		for _, j := range c.checkJobsNow(t) {
			if j.Annotations["synapse.gen0sec.com/check-key"] == got.Hash {
				job = &j
			}
		}
		if job == nil {
			t.Fatalf("run %d: no Job has the key %s", i, got.Hash)
		}
		st := c.checkPod(t, job.Name).Status.ContainerStatuses[0].State.Terminated
		if st == nil {
			t.Fatalf("run %d: the check's container has not ended", i)
		}
		inJob := st.FinishedAt.Sub(job.CreationTimestamp.Time)
		t.Logf("run %d: edit to verdict %s; Job created to container finished %s (second resolution), container ran %s",
			i, verdict.Round(time.Millisecond), inJob, st.FinishedAt.Sub(st.StartedAt.Time))
		perJob, seen = append(perJob, inJob), append(seen, verdict)
		eventually(t, afterASync, "the proxy is ready again", c.ready)
	}
	t.Logf("edit to verdict: %v", seen)
	t.Logf("Job created to container finished: %v", perJob)
}
