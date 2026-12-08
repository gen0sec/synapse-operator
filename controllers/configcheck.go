package controllers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"path"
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

	// checkPatience is how long a check may go without a verdict before it
	// counts as one that could not run.
	checkPatience = 120 * time.Second
	// checkMessageMax caps the refusal text that reaches a condition.
	checkMessageMax = 1024
	// checkUID is the user the check pod runs as. runAsNonRoot needs a number.
	checkUID = 65532
)

// checkInput is everything a check is built from.
type checkInput struct {
	Proxy        *synapsev1alpha1.SynapseProxy
	ConfigSecret string
	ConfigHash   string
	// APIKey is only used to redact it from messages.
	APIKey string
}

// Key identifies a check. A check is valid for one image and one config.
func (in checkInput) Key() string {
	sum := sha256.New()
	for _, part := range []string{in.Proxy.Spec.Image, in.ConfigHash} {
		fmt.Fprintf(sum, "%d:%s\n", len(part), part)
	}
	return hex.EncodeToString(sum.Sum(nil))
}

func checkName(in checkInput) string {
	suffix := "-chk-" + in.Key()[:8]
	name := in.Proxy.Name
	if over := len(name) + len(suffix) - 63; over > 0 {
		name = name[:len(name)-over]
	}
	return name + suffix
}

// buildCheckJob builds the Job and the ConfigMap that holds its stub routes
// file. The check sees the workload's config and nothing else: no
// certificates, no sticky key, no data directory.
func buildCheckJob(in checkInput) (*batchv1.Job, *corev1.ConfigMap) {
	p := in.Proxy
	name := checkName(in)
	podLabels := map[string]string{
		proxyPartLabel:                 proxyPartCheck,
		checkForLabel:                  p.Name,
		"app.kubernetes.io/managed-by": "synapse-operator",
	}
	meta := func() metav1.ObjectMeta {
		labels := map[string]string{}
		for k, v := range podLabels {
			labels[k] = v
		}
		return metav1.ObjectMeta{Namespace: p.Namespace, Name: name, Labels: labels}
	}

	jobMeta := meta()
	jobMeta.OwnerReferences = []metav1.OwnerReference{
		*metav1.NewControllerRef(p, synapsev1alpha1.GroupVersion.WithKind("SynapseProxy")),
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
					ImagePullSecrets:             p.Spec.ImagePullSecrets,
					NodeSelector:                 p.Spec.NodeSelector,
					Tolerations:                  p.Spec.Tolerations,
					Affinity:                     p.Spec.Affinity,
					SecurityContext: &corev1.PodSecurityContext{
						RunAsUser:      kptr.To(int64(checkUID)),
						RunAsGroup:     kptr.To(int64(checkUID)),
						RunAsNonRoot:   kptr.To(true),
						SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
					},
					Containers: []corev1.Container{{
						Name:  "synapse",
						Image: p.Spec.Image,
						Args:  []string{"--config", path.Join(proxyConfigDir, proxyConfigKey), "--check-config"},
						Env:   synapseEnv(),
						SecurityContext: &corev1.SecurityContext{
							Privileged:               kptr.To(false),
							AllowPrivilegeEscalation: kptr.To(false),
							ReadOnlyRootFilesystem:   kptr.To(true),
							RunAsNonRoot:             kptr.To(true),
							Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
							SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
						},
						TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
						VolumeMounts: []corev1.VolumeMount{
							{Name: "config", MountPath: proxyConfigDir, ReadOnly: true},
							{Name: "upstreams", MountPath: path.Dir(proxyUpstreamsFile), ReadOnly: true},
						},
					}},
					Volumes: []corev1.Volume{
						{Name: "config", VolumeSource: corev1.VolumeSource{
							Secret: &corev1.SecretVolumeSource{SecretName: in.ConfigSecret},
						}},
						{Name: "upstreams", VolumeSource: corev1.VolumeSource{
							ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: name}},
						}},
					},
				},
			},
		},
	}

	stub := &corev1.ConfigMap{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: meta(),
		Data:       map[string]string{UpstreamsKey: renderUpstreamsV2(newRenderModel())},
	}
	return job, stub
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
	job, stub := buildCheckJob(in)
	key := client.ObjectKeyFromObject(job)

	if err := c.dropOlder(ctx, in, job.Name); err != nil {
		return checkResult{}, err
	}

	live := &batchv1.Job{}
	err := c.Client.Get(ctx, key, live)
	if apierrors.IsNotFound(err) {
		if err := c.Client.Create(ctx, job); err != nil {
			switch {
			case apierrors.IsAlreadyExists(err):
				return checkResult{State: checkPending}, nil
			case apierrors.IsForbidden(err):
				return checkResult{State: checkNotRun, Message: "the operator may not create check Jobs"}, nil
			}
			return checkResult{}, err
		}
		live = job
	} else if err != nil {
		return checkResult{}, err
	}

	pods := &corev1.PodList{}
	if err := c.Reader.List(ctx, pods, client.InNamespace(key.Namespace), client.MatchingLabels{jobNameLabel: key.Name}); err != nil {
		return checkResult{}, err
	}
	res := checkVerdict(live, pods.Items, c.now(), in.APIKey)
	if res.State == checkPending {
		if err := c.ensureStub(ctx, live, stub); err != nil {
			return checkResult{}, err
		}
	}
	return res, nil
}

// ensureStub creates the routes file the pod waits for. It is owned by the
// Job, so it goes with it. It cannot exist before the Job, which owns it.
func (c *jobChecker) ensureStub(ctx context.Context, job *batchv1.Job, stub *corev1.ConfigMap) error {
	if job.UID == "" {
		return nil
	}
	stub.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "batch/v1", Kind: "Job", Name: job.Name, UID: types.UID(job.UID),
		Controller: kptr.To(true), BlockOwnerDeletion: kptr.To(true),
	}}
	if err := c.Client.Create(ctx, stub); err != nil && !apierrors.IsAlreadyExists(err) {
		return err
	}
	return nil
}

// dropOlder deletes the checks of other keys of this proxy: a newer spec
// replaces a pending check.
func (c *jobChecker) dropOlder(ctx context.Context, in checkInput, keep string) error {
	jobs := &batchv1.JobList{}
	if err := c.Client.List(ctx, jobs, client.InNamespace(in.Proxy.Namespace),
		client.MatchingLabels{proxyPartLabel: proxyPartCheck, checkForLabel: in.Proxy.Name}); err != nil {
		return err
	}
	for i := range jobs.Items {
		j := &jobs.Items[i]
		if j.Name == keep {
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
