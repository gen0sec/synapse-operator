package controllers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kptr "k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// With spec.eastWest.baseline.removeOnDelete, an agent holds a finalizer. A
// delete then runs one Job per node that ran an agent pod, and the finalizer
// goes when every node has answered or cleanupTimeoutSeconds has passed.

// DefaultBaselineCleanupImage is the image of the pods that remove the
// baseline file, unless --baseline-cleanup-image says another.
const DefaultBaselineCleanupImage = "busybox:1.37@sha256:a7dbc319b1438115a207e11930dc4bb3e643dcb3ec0bdd694bb36cd8fad289ec"

const (
	agentCleanupFinalizer = "synapse.gen0sec.com/baseline-cleanup"
	proxyPartCleanup      = "baseline-cleanup"
	// cleanupForLabel names the agent a cleanup Job belongs to. It is not
	// agentLabel: the DaemonSet selects on that one.
	cleanupForLabel = "synapse.gen0sec.com/cleanup-for"

	ReasonBaselineRemoved            = "BaselineRemoved"
	ReasonBaselineCleanupSkipped     = "BaselineCleanupSkipped"
	ReasonBaselineCleanupUnavailable = "BaselineCleanupUnavailable"

	cleanupDefaultTimeout = 300 * time.Second
	cleanupPoll           = 5 * time.Second
	// cleanupMount is where the pod mounts the node directory, and its working
	// directory: what it removes is a relative path under it.
	cleanupMount = "/baseline"
	// baselineFile is the name of the baseline file in its directory.
	baselineFile = "edge-baseline.bin"
)

// agentCleanupWanted is true when the agent asks for its baseline file to be
// removed on delete.
func agentCleanupWanted(spec *synapsev1alpha1.SynapseAgentSpec) bool {
	b := agentBaseline(spec)
	return b != nil && b.Enabled && b.RemoveOnDelete
}

func agentCleanupTimeout(spec *synapsev1alpha1.SynapseAgentSpec) time.Duration {
	if b := agentBaseline(spec); b != nil && b.CleanupTimeoutSeconds != nil {
		return time.Duration(*b.CleanupTimeoutSeconds) * time.Second
	}
	return cleanupDefaultTimeout
}

func (r *SynapseAgentReconciler) liveReader() client.Reader {
	if r.Reader != nil {
		return r.Reader
	}
	return r.Client
}

func (r *SynapseAgentReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *SynapseAgentReconciler) cleanupImage() string {
	if r.CleanupImage != "" {
		return r.CleanupImage
	}
	return DefaultBaselineCleanupImage
}

func (r *SynapseAgentReconciler) event(agent *synapsev1alpha1.SynapseAgent, eventType, reason, message string) {
	if r.Recorder != nil {
		r.Recorder.Event(agent, eventType, reason, message)
	}
}

// syncCleanupFinalizer makes the finalizer match the spec. Without Jobs it
// is never held: nothing could release it.
func (r *SynapseAgentReconciler) syncCleanupFinalizer(ctx context.Context, agent *synapsev1alpha1.SynapseAgent) error {
	wanted := agentCleanupWanted(&agent.Spec)
	if wanted && r.NoJobs {
		r.event(agent, corev1.EventTypeWarning, ReasonBaselineCleanupUnavailable,
			"the operator may not use Jobs: the baseline file stays on the nodes when the agent is deleted")
		wanted = false
	}
	if wanted == controllerutil.ContainsFinalizer(agent, agentCleanupFinalizer) {
		return nil
	}
	base := agent.DeepCopy()
	if wanted {
		controllerutil.AddFinalizer(agent, agentCleanupFinalizer)
	} else {
		controllerutil.RemoveFinalizer(agent, agentCleanupFinalizer)
	}
	return r.Patch(ctx, agent, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
}

func (r *SynapseAgentReconciler) release(ctx context.Context, agent *synapsev1alpha1.SynapseAgent) (ctrl.Result, error) {
	base := agent.DeepCopy()
	controllerutil.RemoveFinalizer(agent, agentCleanupFinalizer)
	err := r.Patch(ctx, agent, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
	return ctrl.Result{}, client.IgnoreNotFound(err)
}

// finalize runs the cleanup of a deleted agent that holds the finalizer.
func (r *SynapseAgentReconciler) finalize(ctx context.Context, agent *synapsev1alpha1.SynapseAgent) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(agent, agentCleanupFinalizer) {
		return ctrl.Result{}, nil
	}
	if !agentCleanupWanted(&agent.Spec) {
		return r.release(ctx, agent)
	}
	if r.NoJobs {
		r.event(agent, corev1.EventTypeWarning, ReasonBaselineCleanupUnavailable,
			"the operator may not use Jobs: the baseline file stays on the nodes")
		return r.release(ctx, agent)
	}

	reader := r.liveReader()
	var jobs batchv1.JobList
	if err := reader.List(ctx, &jobs, client.InNamespace(agent.Namespace),
		client.MatchingLabels{proxyPartLabel: proxyPartCleanup, cleanupForLabel: agent.Name}); err != nil {
		return ctrl.Result{}, err
	}
	var pods corev1.PodList
	if err := reader.List(ctx, &pods, client.InNamespace(agent.Namespace), client.MatchingLabels(agentSelector(agent))); err != nil {
		return ctrl.Result{}, err
	}

	// A node that has a Job stays in the set when its agent pod is gone.
	byNode := map[string]*batchv1.Job{}
	for i := range jobs.Items {
		byNode[jobs.Items[i].Spec.Template.Spec.NodeName] = &jobs.Items[i]
	}
	for i := range pods.Items {
		if node := pods.Items[i].Spec.NodeName; node != "" {
			if _, ok := byNode[node]; !ok {
				byNode[node] = nil
			}
		}
	}
	nodes := make([]string, 0, len(byNode))
	for node := range byNode {
		nodes = append(nodes, node)
	}
	slices.Sort(nodes)

	timeout := agentCleanupTimeout(&agent.Spec)
	deadline := agent.DeletionTimestamp.Add(timeout)
	var pending, failed []string
	for _, node := range nodes {
		job := byNode[node]
		if job == nil {
			job = buildCleanupJob(agent, node, r.cleanupImage())
			if err := r.Create(ctx, job); err != nil && !apierrors.IsAlreadyExists(err) {
				return ctrl.Result{}, err
			}
			pending = append(pending, node)
			continue
		}
		var jobPods corev1.PodList
		if err := reader.List(ctx, &jobPods, client.InNamespace(agent.Namespace), client.MatchingLabels{jobNameLabel: job.Name}); err != nil {
			return ctrl.Result{}, err
		}
		switch cleanupVerdict(job, jobPods.Items) {
		case cleanupRemoved:
		case cleanupFailed:
			failed = append(failed, node)
		default:
			pending = append(pending, node)
		}
	}

	left := deadline.Sub(r.now())
	if len(pending) > 0 && left > 0 {
		return ctrl.Result{RequeueAfter: min(cleanupPoll, max(left, time.Second))}, nil
	}

	var notDone []string
	for _, node := range failed {
		notDone = append(notDone, node+" (the removal failed)")
	}
	for _, node := range pending {
		notDone = append(notDone, fmt.Sprintf("%s (no answer in %d seconds)", node, int(timeout.Seconds())))
	}
	if len(notDone) > 0 {
		r.event(agent, corev1.EventTypeWarning, ReasonBaselineCleanupSkipped,
			"the baseline file was not removed from: "+strings.Join(notDone, ", "))
	} else if len(nodes) > 0 {
		r.event(agent, corev1.EventTypeNormal, ReasonBaselineRemoved, fmt.Sprintf("removed the baseline file on %d node(s)", len(nodes)))
	}
	return r.release(ctx, agent)
}

type cleanupState int

const (
	cleanupPending cleanupState = iota
	cleanupRemoved
	cleanupFailed
)

// cleanupVerdict reads the pods of a cleanup Job, and the Job.
func cleanupVerdict(job *batchv1.Job, pods []corev1.Pod) cleanupState {
	for _, pod := range pods {
		for _, cs := range pod.Status.ContainerStatuses {
			if t := cs.State.Terminated; t != nil {
				if t.ExitCode == 0 {
					return cleanupRemoved
				}
				return cleanupFailed
			}
		}
	}
	for _, c := range job.Status.Conditions {
		if c.Status != corev1.ConditionTrue {
			continue
		}
		switch c.Type {
		case batchv1.JobComplete:
			return cleanupRemoved
		case batchv1.JobFailed:
			return cleanupFailed
		}
	}
	return cleanupPending
}

func cleanupJobName(agent string, node string) string {
	sum := sha256.Sum256([]byte(node))
	suffix := "-bl-" + hex.EncodeToString(sum[:])[:8]
	if over := len(agent) + len(suffix) - 63; over > 0 {
		agent = agent[:len(agent)-over]
	}
	return agent + suffix
}

// buildCleanupJob builds the Job that removes the baseline file on one node.
// What the pod runs is made here from the agent's namespace and name, which
// the API server validates, and from spec.eastWest.baseline.hostPath, which
// the CRD restricts. No other field of the spec reaches it.
func buildCleanupJob(agent *synapsev1alpha1.SynapseAgent, node, image string) *batchv1.Job {
	dir := agentBaselineHostDir(agent)
	// The default directory is the operator's own, so the agent's directory
	// in it goes. A path the user chose is not the operator's to remove: only
	// the file in it.
	args := []string{"-f", "--", baselineFile}
	if b := agentBaseline(&agent.Spec); b == nil || b.HostPath == "" {
		dir = agentBaselineRoot
		args = []string{"-rf", "--", agent.Namespace + "/" + agent.Name}
	}
	labels := map[string]string{
		proxyPartLabel:                 proxyPartCleanup,
		cleanupForLabel:                agent.Name,
		"app.kubernetes.io/managed-by": "synapse-operator",
	}
	podLabels := map[string]string{}
	for k, v := range labels {
		podLabels[k] = v
	}
	timeout := int64(agentCleanupTimeout(&agent.Spec).Seconds())
	return &batchv1.Job{
		TypeMeta: metav1.TypeMeta{APIVersion: "batch/v1", Kind: "Job"},
		ObjectMeta: metav1.ObjectMeta{
			Namespace: agent.Namespace,
			Name:      cleanupJobName(agent.Name, node),
			Labels:    labels,
			OwnerReferences: []metav1.OwnerReference{
				*metav1.NewControllerRef(agent, synapsev1alpha1.GroupVersion.WithKind("SynapseAgent")),
			},
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:          kptr.To(int32(0)),
			ActiveDeadlineSeconds: kptr.To(timeout),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: podLabels},
				Spec: corev1.PodSpec{
					RestartPolicy:                corev1.RestartPolicyNever,
					NodeName:                     node,
					AutomountServiceAccountToken: kptr.To(false),
					EnableServiceLinks:           kptr.To(false),
					ImagePullSecrets:             agent.Spec.ImagePullSecrets,
					Tolerations:                  agentTolerations(&agent.Spec),
					SecurityContext: &corev1.PodSecurityContext{
						RunAsUser:      kptr.To(int64(0)),
						RunAsNonRoot:   kptr.To(false),
						SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
					},
					Containers: []corev1.Container{{
						Name:       "cleanup",
						Image:      image,
						Command:    []string{"rm"},
						Args:       args,
						WorkingDir: cleanupMount,
						SecurityContext: &corev1.SecurityContext{
							Privileged:               kptr.To(false),
							AllowPrivilegeEscalation: kptr.To(false),
							ReadOnlyRootFilesystem:   kptr.To(true),
							RunAsUser:                kptr.To(int64(0)),
							RunAsNonRoot:             kptr.To(false),
							Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
							SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
						},
						TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
						VolumeMounts:             []corev1.VolumeMount{{Name: "baseline", MountPath: cleanupMount}},
					}},
					Volumes: []corev1.Volume{{Name: "baseline", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{
						Path: dir,
						Type: kptr.To(corev1.HostPathDirectoryOrCreate),
					}}}},
				},
			},
		},
	}
}
