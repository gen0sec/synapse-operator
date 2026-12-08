package controllers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	kptr "k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// A configuration check runs the workload's own image with --check-config
// against the rendered config, before the config reaches the Deployment.

const (
	proxyPartCheck = "check"
	// checkForLabel names the proxy a check belongs to. It is not proxyLabel:
	// the workload's selector and Service select on that one.
	checkForLabel = "synapse.gen0sec.com/check-for"
	// jobNameLabel is set by the Job controller on the pods of a Job.
	jobNameLabel = "job-name"

	checkKeyAnnotation  = "synapse.gen0sec.com/check-key"
	checkPullAnnotation = "synapse.gen0sec.com/check-pull"
	// checkGenAnnotation is the generation a Job was made for when it checks
	// a refusal again.
	checkGenAnnotation = "synapse.gen0sec.com/check-generation"

	// checkPatience is how long a check may go without a verdict before it
	// counts as one that could not run.
	checkPatience = 120 * time.Second
	// checkMessageMax caps the refusal text that reaches a condition.
	checkMessageMax = 1024
	// checkUID is the user the check pod runs as. runAsNonRoot needs a number.
	checkUID = 65532
)

// checkInput is everything a check is built from. It is the same for every
// workload; what differs is how its pod is made, which the workload says.
type checkInput struct {
	// Owner controls the Job and is the one the Job is looked up by. Kind is
	// its kind.
	Owner client.Object
	Kind  string
	Image string
	// ConfigHash is what the check is valid for, besides the image.
	ConfigHash string
	// APIKey is only used to redact it from messages.
	APIKey string
	Policy synapsev1alpha1.ConfigCheckPolicy

	ImagePullSecrets []corev1.LocalObjectReference
	NodeSelector     map[string]string
	Tolerations      []corev1.Toleration
	Affinity         *corev1.Affinity

	// RunAsRoot runs the check pod as uid 0, with no capabilities, for a
	// workload that reads its files as root. Otherwise it runs as checkUID.
	RunAsRoot bool
	// Unmirrored names the volumes the workload mounts that the pod cannot
	// have. A refusal may come from them, so it is no verdict.
	Unmirrored []string
	// Generation is the generation of the owner the check is for. A refusal
	// reached at another generation is checked again.
	Generation int64
	// Recheck is the generation of a refusal that is checked again: the Job
	// of the same key is replaced unless it was made for that generation. 0
	// means the Job of the key stands.
	Recheck int64

	// Args are the arguments of the Synapse container.
	Args []string
	// Volumes and Mounts are what the pod mounts besides the companion.
	Volumes []corev1.Volume
	Mounts  []corev1.VolumeMount
	// Companion builds the ConfigMap or Secret the pod also mounts, from the
	// metadata of the Job it is named after. It is owned by the Job, so it
	// goes with it.
	Companion func(metav1.ObjectMeta) client.Object
	// CompanionVolume and CompanionMountPath say where it is mounted.
	CompanionVolume    string
	CompanionMountPath string
}

// Key identifies a check. A check is valid for one image and one config.
func (in checkInput) Key() string {
	sum := sha256.New()
	for _, part := range []string{in.Image, in.ConfigHash} {
		fmt.Fprintf(sum, "%d:%s\n", len(part), part)
	}
	return hex.EncodeToString(sum.Sum(nil))
}

// checkName names the Job and its candidate. A re-check of the same key has
// its own name: the Job it replaces is still being deleted, with its
// candidate, when the new one is made.
func checkName(in checkInput) string {
	id := in.Key()
	if in.Recheck != 0 {
		sum := sha256.Sum256([]byte(id + "/" + strconv.FormatInt(in.Recheck, 10)))
		id = hex.EncodeToString(sum[:])
	}
	suffix := "-chk-" + id[:8]
	name := in.Owner.GetName()
	if over := len(name) + len(suffix) - 63; over > 0 {
		name = name[:len(name)-over]
	}
	return name + suffix
}

// buildCheckJob builds the Job and the companion object that holds the files
// the check reads. The check sees the workload's config and nothing else.
func buildCheckJob(in checkInput) (*batchv1.Job, client.Object) {
	name := checkName(in)
	podLabels := map[string]string{
		proxyPartLabel:                 proxyPartCheck,
		checkForLabel:                  in.Owner.GetName(),
		"app.kubernetes.io/managed-by": "synapse-operator",
	}
	meta := func() metav1.ObjectMeta {
		labels := map[string]string{}
		for k, v := range podLabels {
			labels[k] = v
		}
		return metav1.ObjectMeta{Namespace: in.Owner.GetNamespace(), Name: name, Labels: labels}
	}

	uid := int64(checkUID)
	if in.RunAsRoot {
		uid = 0
	}
	jobMeta := meta()
	jobMeta.Annotations = map[string]string{checkKeyAnnotation: in.Key()}
	if in.Recheck != 0 {
		jobMeta.Annotations[checkGenAnnotation] = strconv.FormatInt(in.Recheck, 10)
	}
	jobMeta.OwnerReferences = []metav1.OwnerReference{
		*metav1.NewControllerRef(in.Owner, synapsev1alpha1.GroupVersion.WithKind(in.Kind)),
	}
	companion := in.Companion(meta())
	var source corev1.VolumeSource
	switch companion.(type) {
	case *corev1.Secret:
		source.Secret = &corev1.SecretVolumeSource{SecretName: name}
	default:
		source.ConfigMap = &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: name}}
	}
	job := &batchv1.Job{
		TypeMeta:   metav1.TypeMeta{APIVersion: "batch/v1", Kind: "Job"},
		ObjectMeta: jobMeta,
		Spec: batchv1.JobSpec{
			BackoffLimit:            kptr.To(int32(0)),
			TTLSecondsAfterFinished: kptr.To(int32(600)),
			ActiveDeadlineSeconds:   kptr.To(int64(600)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: meta().Labels},
				Spec: corev1.PodSpec{
					RestartPolicy:                corev1.RestartPolicyNever,
					AutomountServiceAccountToken: kptr.To(false),
					EnableServiceLinks:           kptr.To(false),
					ImagePullSecrets:             in.ImagePullSecrets,
					NodeSelector:                 in.NodeSelector,
					Tolerations:                  in.Tolerations,
					Affinity:                     in.Affinity,
					SecurityContext: &corev1.PodSecurityContext{
						RunAsUser:      kptr.To(uid),
						RunAsGroup:     kptr.To(uid),
						RunAsNonRoot:   kptr.To(!in.RunAsRoot),
						SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
					},
					Containers: []corev1.Container{{
						Name:  "synapse",
						Image: in.Image,
						Args:  in.Args,
						Env:   synapseEnv(),
						SecurityContext: &corev1.SecurityContext{
							Privileged:               kptr.To(false),
							AllowPrivilegeEscalation: kptr.To(false),
							ReadOnlyRootFilesystem:   kptr.To(true),
							RunAsNonRoot:             kptr.To(!in.RunAsRoot),
							Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
							SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
						},
						TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
						VolumeMounts: append(slices.Clone(in.Mounts),
							corev1.VolumeMount{Name: in.CompanionVolume, MountPath: in.CompanionMountPath, ReadOnly: true}),
					}},
					Volumes: append(slices.Clone(in.Volumes), corev1.Volume{Name: in.CompanionVolume, VolumeSource: source}),
				},
			},
		},
	}

	return job, companion
}

type checkState int

const (
	// checkPending means no verdict yet.
	checkPending checkState = iota
	checkPassed
	// checkFailed means Synapse refused the config.
	checkFailed
	// checkNotRun means the check gave no verdict about the config.
	checkNotRun
	// checkImagePull means the image cannot be pulled.
	checkImagePull
)

func (s checkState) String() string {
	return [...]string{"pending", "passed", "failed", "not run", "image pull"}[s]
}

type checkResult struct {
	State   checkState
	Message string
}

// Checker runs a configuration check. A nil Checker on the reconciler means
// no check.
type Checker interface {
	Check(ctx context.Context, in checkInput) (checkResult, error)
}

// checkVerdict reads the Job and its pods. Exit 0 passes and exit 1 is a
// refusal; every other outcome says nothing about the config.
func checkVerdict(job *batchv1.Job, pods []corev1.Pod, now time.Time, apiKey string) checkResult {
	var pulling string
	for _, pod := range pods {
		for _, cs := range pod.Status.ContainerStatuses {
			if t := cs.State.Terminated; t != nil {
				switch t.ExitCode {
				case 0:
					return checkResult{State: checkPassed}
				case 1:
					msg := checkMessage(t.Message, apiKey)
					if msg == "" {
						msg = "synapse --check-config exited 1"
					}
					return checkResult{State: checkFailed, Message: msg}
				default:
					return checkResult{State: checkNotRun, Message: fmt.Sprintf("the check ended with exit code %d", t.ExitCode)}
				}
			}
			if w := cs.State.Waiting; w != nil {
				switch w.Reason {
				case "ImagePullBackOff", "ErrImagePull", "InvalidImageName":
					pulling = w.Reason
				}
			}
		}
	}
	for _, c := range job.Status.Conditions {
		if c.Status != corev1.ConditionTrue {
			continue
		}
		switch c.Type {
		case batchv1.JobComplete:
			return checkResult{State: checkPassed}
		case batchv1.JobFailed:
			if pulling == "" {
				pulling = job.Annotations[checkPullAnnotation]
			}
			if pulling == "" {
				return checkResult{State: checkNotRun, Message: "the check Job failed: " + c.Reason}
			}
		}
	}
	if pulling != "" {
		return checkResult{State: checkImagePull, Message: "the image cannot be pulled: " + pulling}
	}
	if now.Sub(job.CreationTimestamp.Time) > checkPatience {
		return checkResult{State: checkNotRun, Message: fmt.Sprintf("the check gave no verdict in %d seconds", int(checkPatience.Seconds()))}
	}
	return checkResult{State: checkPending}
}

// checkMessage keeps the error lines of what Synapse printed, drops the API
// key and caps the result.
func checkMessage(raw, apiKey string) string {
	var keep []string
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "error:") {
			keep = append(keep, line)
		}
	}
	msg := strings.Join(keep, "\n")
	if apiKey != "" {
		msg = strings.ReplaceAll(msg, apiKey, "[redacted]")
	}
	if len(msg) > checkMessageMax {
		msg = msg[:checkMessageMax]
		for !utf8.ValidString(msg) {
			msg = msg[:len(msg)-1]
		}
	}
	return msg
}

// jobChecker runs checks as Jobs.
type jobChecker struct {
	Client client.Client
	// Reader lists the check pods without a pod informer.
	Reader client.Reader
	Now    func() time.Time
}

func (c *jobChecker) Check(ctx context.Context, in checkInput) (checkResult, error) {
	job, companion := buildCheckJob(in)
	key := client.ObjectKeyFromObject(job)

	if err := c.dropOlder(ctx, in, job.Name); err != nil {
		return checkResult{}, err
	}

	live := &batchv1.Job{}
	err := c.Client.Get(ctx, key, live)
	if apierrors.IsNotFound(err) {
		res, found, cerr := c.create(ctx, job)
		if cerr != nil || found == nil {
			return res, cerr
		}
		live, err = found, nil
	}
	switch {
	case err != nil:
		return checkResult{}, err
	case !metav1.IsControlledBy(live, in.Owner):
		return checkResult{State: checkNotRun, Message: fmt.Sprintf("a Job named %s exists and the %s does not control it", live.Name, strings.ToLower(in.Kind[len("Synapse"):]))}, nil
	case live.Annotations[checkKeyAnnotation] != in.Key():
		if err := c.remove(ctx, live); err != nil {
			return checkResult{}, err
		}
		res, _, err := c.create(ctx, job)
		return res, err
	}

	pods := &corev1.PodList{}
	if err := c.Reader.List(ctx, pods, client.InNamespace(key.Namespace), client.MatchingLabels{jobNameLabel: key.Name}); err != nil {
		return checkResult{}, err
	}
	// A Job of the same name has the same label on its pods: only those the
	// Job controls are its own.
	var own []corev1.Pod
	for i := range pods.Items {
		if metav1.IsControlledBy(&pods.Items[i], live) {
			own = append(own, pods.Items[i])
		}
	}
	res := checkVerdict(live, own, c.now(), in.APIKey)
	switch res.State {
	case checkPending:
		if err := c.ensureCompanion(ctx, live, companion); err != nil {
			return checkResult{}, err
		}
	case checkImagePull:
		if live.Annotations[checkPullAnnotation] == "" {
			if err := c.recordPull(ctx, live, res.Message); err != nil {
				return checkResult{}, err
			}
		}
	case checkNotRun:
		// A Required check that gave no verdict is run again at the retry.
		// The Job it reads is finished or timed out and would say the same.
		if in.Policy == synapsev1alpha1.ConfigCheckRequired && c.now().Sub(live.CreationTimestamp.Time) >= checkNotRunRetry {
			if err := c.remove(ctx, live); err != nil {
				return checkResult{}, err
			}
			res, _, err := c.create(ctx, job)
			return res, err
		}
	}
	return res, nil
}

// create makes the Job. When one of that name is there that the cache cannot
// show (it lacks the labels the cache selects on), it is read from the API
// server and returned.
func (c *jobChecker) create(ctx context.Context, job *batchv1.Job) (checkResult, *batchv1.Job, error) {
	err := c.Client.Create(ctx, job)
	switch {
	case err == nil:
		return checkResult{State: checkPending}, nil, nil
	case apierrors.IsAlreadyExists(err):
		existing := &batchv1.Job{}
		switch err := c.Reader.Get(ctx, client.ObjectKeyFromObject(job), existing); {
		case apierrors.IsNotFound(err):
			return checkResult{State: checkPending}, nil, nil
		case err != nil:
			return checkResult{}, nil, err
		}
		return checkResult{}, existing, nil
	case apierrors.IsForbidden(err):
		return checkResult{State: checkNotRun, Message: "the operator may not create check Jobs"}, nil, nil
	}
	return checkResult{}, nil, err
}

func (c *jobChecker) remove(ctx context.Context, job *batchv1.Job) error {
	err := c.Client.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationBackground))
	return client.IgnoreNotFound(err)
}

// recordPull keeps the pull failure on the Job: the pod that showed it goes
// when the Job's deadline ends.
func (c *jobChecker) recordPull(ctx context.Context, job *batchv1.Job, message string) error {
	reason := strings.TrimPrefix(message, "the image cannot be pulled: ")
	base := job.DeepCopy()
	if job.Annotations == nil {
		job.Annotations = map[string]string{}
	}
	job.Annotations[checkPullAnnotation] = reason
	return client.IgnoreNotFound(c.Client.Patch(ctx, job, client.MergeFrom(base)))
}

// ensureCompanion creates the files the pod waits for. It is owned by the
// Job, so it goes with it. It cannot exist before the Job, which owns it.
func (c *jobChecker) ensureCompanion(ctx context.Context, job *batchv1.Job, companion client.Object) error {
	if job.UID == "" {
		return nil
	}
	companion.SetOwnerReferences([]metav1.OwnerReference{{
		APIVersion: "batch/v1", Kind: "Job", Name: job.Name, UID: types.UID(job.UID),
		Controller: kptr.To(true), BlockOwnerDeletion: kptr.To(true),
	}})
	err := c.Client.Create(ctx, companion)
	if !apierrors.IsAlreadyExists(err) {
		return err
	}
	// One that this Job does not control holds another Job's files, and the
	// pod must not read it. An older check of this owner left it: it goes,
	// and the next pass makes ours.
	existing := companion.DeepCopyObject().(client.Object)
	if err := c.Reader.Get(ctx, client.ObjectKeyFromObject(companion), existing); err != nil {
		return client.IgnoreNotFound(err)
	}
	if metav1.IsControlledBy(existing, job) {
		return nil
	}
	ref := metav1.GetControllerOf(existing)
	if ref != nil && ref.Kind == "Job" && existing.GetLabels()[proxyPartLabel] == proxyPartCheck &&
		existing.GetLabels()[checkForLabel] == companion.GetLabels()[checkForLabel] {
		return client.IgnoreNotFound(c.Client.Delete(ctx, existing, client.Preconditions{UID: kptr.To(existing.GetUID())}))
	}
	return nil
}

// dropOlder deletes the checks of other keys of this owner: a newer spec
// replaces a pending check.
func (c *jobChecker) dropOlder(ctx context.Context, in checkInput, keep string) error {
	jobs := &batchv1.JobList{}
	if err := c.Client.List(ctx, jobs, client.InNamespace(in.Owner.GetNamespace()),
		client.MatchingLabels{proxyPartLabel: proxyPartCheck, checkForLabel: in.Owner.GetName()}); err != nil {
		return err
	}
	for i := range jobs.Items {
		j := &jobs.Items[i]
		if j.Name == keep || !metav1.IsControlledBy(j, in.Owner) {
			continue
		}
		if err := c.Client.Delete(ctx, j, client.PropagationPolicy(metav1.DeletePropagationBackground)); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	return nil
}

func (c *jobChecker) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

const (
	checkPendingRetry = 10 * time.Second
	checkNotRunRetry  = 5 * time.Minute
)

// checkPolicy is the policy of a workload's spec, IfPossible when unset.
func checkPolicy(spec *synapsev1alpha1.ConfigCheckSpec) synapsev1alpha1.ConfigCheckPolicy {
	if spec != nil && spec.Policy != "" {
		return spec.Policy
	}
	return synapsev1alpha1.ConfigCheckIfPossible
}

// checkDecision is what a workload's reconciler does with a check's result.
// Both controllers read it the same way.
type checkDecision struct {
	// Held says the config does not go out.
	Held bool
	// Record says the status holds Status, which is nil to clear it.
	Record bool
	Status *synapsev1alpha1.ConfigCheckStatus
	// Invalid says the spec is refused: ConfigValid is False and Message is
	// the reason. Otherwise a non-empty Reason is a hold that is not the
	// user's error, and ConfigValid is Unknown.
	Invalid bool
	Reason  string
	Message string
	Requeue time.Duration
	// Event is a Warning to raise, when non-empty.
	Event string
}

// Valid is the ConfigValid condition of a hold that is not an error.
func (d checkDecision) Valid() metav1.Condition {
	return metav1.Condition{Type: ConditionConfigValid, Status: metav1.ConditionUnknown, Reason: d.Reason, Message: d.Message}
}

// decideCheck runs the check for in, unless the status already holds its
// verdict. valid is the ConfigValid condition now stored, which keeps the
// message of an earlier refusal.
func decideCheck(ctx context.Context, checker Checker, in checkInput, prior *synapsev1alpha1.ConfigCheckStatus, valid *metav1.Condition) (checkDecision, error) {
	policy := in.Policy
	if policy == synapsev1alpha1.ConfigCheckOff {
		return checkDecision{Record: true}, nil
	}
	key := in.Key()

	// A finished verdict stands for its key, even once its Job is gone.
	if prior != nil && prior.Hash == key {
		switch {
		case prior.Result == synapsev1alpha1.ConfigCheckPassed,
			prior.Result == synapsev1alpha1.ConfigCheckNotRun && policy == synapsev1alpha1.ConfigCheckIfPossible:
			return checkDecision{}, nil
		case prior.Result == synapsev1alpha1.ConfigCheckFailed && prior.Generation != in.Generation:
			// What the check reads outside the key may have changed with
			// the spec: the refusal is checked again.
			in.Recheck = in.Generation
		case prior.Result == synapsev1alpha1.ConfigCheckFailed:
			msg := "synapse --check-config refused the configuration"
			if valid != nil && valid.Reason == ReasonCheckConfigFailed {
				msg = valid.Message
			}
			return checkDecision{Held: true, Invalid: true, Message: msg}, nil
		}
	}

	res, err := checker.Check(ctx, in)
	if err != nil {
		return checkDecision{}, err
	}
	if res.State == checkFailed && len(in.Unmirrored) > 0 {
		// The refusal may come from a volume the check does not have.
		res = checkResult{State: checkNotRun, Message: fmt.Sprintf("synapse refused the configuration, but the check cannot mirror the volumes %s: %s",
			strings.Join(in.Unmirrored, ", "), res.Message)}
	}
	record := func(result synapsev1alpha1.ConfigCheckResult) (bool, *synapsev1alpha1.ConfigCheckStatus) {
		return true, &synapsev1alpha1.ConfigCheckStatus{Hash: key, Result: result, Generation: in.Generation}
	}
	var d checkDecision
	switch res.State {
	case checkPassed:
		d.Record, d.Status = record(synapsev1alpha1.ConfigCheckPassed)
	case checkFailed:
		d.Record, d.Status = record(synapsev1alpha1.ConfigCheckFailed)
		d.Held, d.Invalid, d.Message = true, true, res.Message
	case checkImagePull:
		d.Held, d.Reason, d.Message, d.Requeue = true, ReasonCheckImageNotPulled, res.Message, checkPendingRetry
	case checkNotRun:
		if policy == synapsev1alpha1.ConfigCheckIfPossible {
			d.Record, d.Status = record(synapsev1alpha1.ConfigCheckNotRun)
			d.Event = "the configuration was applied without a check: " + res.Message
			return d, nil
		}
		d.Held, d.Reason, d.Requeue = true, ReasonCheckConfigNotRun, checkNotRunRetry
		d.Message = "the configuration could not be checked, and policy Required holds it: " + res.Message
	default:
		d.Held, d.Reason, d.Requeue = true, ReasonCheckPending, checkPendingRetry
		d.Message = "waiting for synapse --check-config"
	}
	return d, nil
}
