package controllers

import (
	"context"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	kptr "k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// jobCheckerEnv is a jobChecker over a client that has no Job controller and
// no kubelet: the tests play them.
type jobCheckerEnv struct {
	t   *testing.T
	ctx context.Context
	c   client.Client
	jc  *jobChecker
	in  checkInput
	now time.Time
}

func newJobCheckerEnv(t *testing.T) *jobCheckerEnv {
	t.Helper()
	e := &jobCheckerEnv{t: t, ctx: context.Background(), in: testCheckInput(), now: time.Now()}
	// The API server stamps what it creates.
	c := fake.NewClientBuilder().WithScheme(proxyTestScheme(t)).
		WithStatusSubresource(&batchv1.Job{}, &corev1.Pod{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if ts := obj.GetCreationTimestamp(); ts.IsZero() {
					obj.SetCreationTimestamp(metav1.NewTime(e.now))
				}
				if obj.GetUID() == "" {
					obj.SetUID(uuid.NewUUID())
				}
				return c.Create(ctx, obj, opts...)
			},
		}).Build()
	e.c = c
	e.in.Owner.SetUID(types.UID("proxy-uid"))
	e.jc = &jobChecker{Client: c, Reader: c, Now: func() time.Time { return e.now }}
	return e
}

func (e *jobCheckerEnv) check() checkResult {
	e.t.Helper()
	res, err := e.jc.Check(e.ctx, e.in)
	if err != nil {
		e.t.Fatal(err)
	}
	return res
}

func (e *jobCheckerEnv) job() *batchv1.Job {
	e.t.Helper()
	job, _ := buildCheckJob(e.in)
	got := &batchv1.Job{}
	if err := e.c.Get(e.ctx, client.ObjectKeyFromObject(job), got); err != nil {
		e.t.Fatal(err)
	}
	return got
}

func (e *jobCheckerEnv) jobExists() bool {
	e.t.Helper()
	job, _ := buildCheckJob(e.in)
	err := e.c.Get(e.ctx, client.ObjectKeyFromObject(job), &batchv1.Job{})
	if err != nil && !apierrors.IsNotFound(err) {
		e.t.Fatal(err)
	}
	return err == nil
}

func (e *jobCheckerEnv) pod(job *batchv1.Job, state corev1.ContainerState) {
	e.t.Helper()
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: job.Namespace, Name: job.Name + "-pod", Labels: map[string]string{jobNameLabel: job.Name},
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(job, batchv1.SchemeGroupVersion.WithKind("Job"))},
	}}
	if err := e.c.Create(e.ctx, pod); err != nil {
		e.t.Fatal(err)
	}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "synapse", State: state}}
	if err := e.c.Status().Update(e.ctx, pod); err != nil {
		e.t.Fatal(err)
	}
}

func (e *jobCheckerEnv) dropPods() {
	e.t.Helper()
	if err := e.c.DeleteAllOf(e.ctx, &corev1.Pod{}, client.InNamespace(e.in.Owner.GetNamespace())); err != nil {
		e.t.Fatal(err)
	}
}

// a pre-existing Job that has the name of the check, as built, with edits.
func (e *jobCheckerEnv) plant(edit func(*batchv1.Job)) *batchv1.Job {
	e.t.Helper()
	job, _ := buildCheckJob(e.in)
	edit(job)
	if err := e.c.Create(e.ctx, job); err != nil {
		e.t.Fatal(err)
	}
	return job
}

// collectGarbage removes the Secrets and ConfigMaps whose Job is gone, as the
// garbage collector does on a cluster. envtest has none.
func collectGarbage(t *testing.T, k8s client.Client, ns string) {
	t.Helper()
	ctx := context.Background()
	var jobs batchv1.JobList
	var secrets corev1.SecretList
	var configMaps corev1.ConfigMapList
	for _, list := range []client.ObjectList{&jobs, &secrets, &configMaps} {
		if err := k8s.List(ctx, list, client.InNamespace(ns)); err != nil {
			t.Fatal(err)
		}
	}
	live := map[types.UID]bool{}
	for _, j := range jobs.Items {
		live[j.UID] = true
	}
	var owned []client.Object
	for i := range secrets.Items {
		owned = append(owned, &secrets.Items[i])
	}
	for i := range configMaps.Items {
		owned = append(owned, &configMaps.Items[i])
	}
	for _, o := range owned {
		if ref := metav1.GetControllerOf(o); ref == nil || ref.Kind != "Job" || live[ref.UID] {
			continue
		}
		if err := k8s.Delete(ctx, o); err != nil {
			t.Fatal(err)
		}
	}
}

func TestJobChecker_PullFailureSurvivesTheDeadline(t *testing.T) {
	e := newJobCheckerEnv(t)
	if res := e.check(); res.State != checkPending {
		t.Fatalf("a new check is %v, want pending", res.State)
	}
	job := e.job()
	e.pod(job, corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}})
	if res := e.check(); res.State != checkImagePull {
		t.Fatalf("a pod that cannot pull gives %v, want image pull", res.State)
	}

	// The Job's deadline ends it and the Job controller deletes its pod.
	e.dropPods()
	job = e.job()
	job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: "DeadlineExceeded"}}
	if err := e.c.Status().Update(e.ctx, job); err != nil {
		t.Fatal(err)
	}
	e.now = e.now.Add(11 * time.Minute)

	res := e.check()
	if res.State != checkImagePull {
		t.Fatalf("after the deadline the verdict is %v (%q), want image pull", res.State, res.Message)
	}
	if !strings.Contains(res.Message, "ImagePullBackOff") {
		t.Errorf("message is %q", res.Message)
	}
}

func TestJobChecker_DeadlineWithoutAPullFailureIsNotRun(t *testing.T) {
	e := newJobCheckerEnv(t)
	e.check()
	job := e.job()
	job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Reason: "DeadlineExceeded"}}
	if err := e.c.Status().Update(e.ctx, job); err != nil {
		t.Fatal(err)
	}
	if res := e.check(); res.State != checkNotRun {
		t.Fatalf("a Job that never failed to pull gives %v, want not run", res.State)
	}
}

func TestJobChecker_ADifferentJobOfTheSameNameIsNotTrusted(t *testing.T) {
	foreign := func(j *batchv1.Job) {
		j.OwnerReferences = []metav1.OwnerReference{{
			APIVersion: "v1", Kind: "ConfigMap", Name: "someone", UID: "else", Controller: kptr.To(true),
		}}
	}
	unowned := func(j *batchv1.Job) { j.OwnerReferences = nil }

	for name, edit := range map[string]func(*batchv1.Job){"owned by another": foreign, "owned by nobody": unowned} {
		t.Run(name, func(t *testing.T) {
			e := newJobCheckerEnv(t)
			job := e.plant(edit)
			// It says the config passed. It is not ours to believe.
			e.pod(job, corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}})

			res := e.check()
			if res.State != checkNotRun {
				t.Fatalf("verdict is %v, want not run", res.State)
			}
			if !strings.Contains(res.Message, job.Name) {
				t.Errorf("the message does not name the Job: %q", res.Message)
			}
			if !e.jobExists() {
				t.Error("a Job the proxy does not control was deleted")
			}
		})
	}
}

func TestJobChecker_OwnJobOfAnotherKeyIsReplaced(t *testing.T) {
	for name, annotations := range map[string]map[string]string{
		"a different key": {checkKeyAnnotation: "not-this-key"},
		"no key":          nil,
	} {
		t.Run(name, func(t *testing.T) {
			e := newJobCheckerEnv(t)
			job := e.plant(func(j *batchv1.Job) { j.Annotations = annotations })
			e.pod(job, corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}})

			res := e.check()
			if res.State == checkPassed {
				t.Fatal("the verdict of a Job with another key was used")
			}
			if got := e.job().Annotations[checkKeyAnnotation]; got != e.in.Key() {
				t.Errorf("the Job that is there now has key %q, want %q", got, e.in.Key())
			}
		})
	}
}

func TestJobChecker_TrustsItsOwnJobByKey(t *testing.T) {
	e := newJobCheckerEnv(t)
	e.check()
	if got := e.job().Annotations[checkKeyAnnotation]; got != e.in.Key() {
		t.Fatalf("the Job's key is %q, want %q", got, e.in.Key())
	}
	e.check() // the candidate
	e.pod(e.job(), corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}})
	if res := e.check(); res.State != checkPassed {
		t.Fatalf("verdict is %v, want passed", res.State)
	}
}

func TestJobChecker_DropOlderLeavesJobsItDoesNotControl(t *testing.T) {
	e := newJobCheckerEnv(t)
	other := func(name string, owner []metav1.OwnerReference) {
		j := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
			Namespace: e.in.Owner.GetNamespace(), Name: name, OwnerReferences: owner,
			Labels: map[string]string{proxyPartLabel: proxyPartCheck, checkForLabel: e.in.Owner.GetName()},
		}}
		if err := e.c.Create(e.ctx, j); err != nil {
			t.Fatal(err)
		}
	}
	other("someone-elses", nil)
	other("ours-and-older", []metav1.OwnerReference{*metav1.NewControllerRef(e.in.Owner, synapsev1alpha1.GroupVersion.WithKind("SynapseProxy"))})

	e.check()

	var jobs batchv1.JobList
	if err := e.c.List(e.ctx, &jobs); err != nil {
		t.Fatal(err)
	}
	have := map[string]bool{}
	for _, j := range jobs.Items {
		have[j.Name] = true
	}
	if !have["someone-elses"] {
		t.Error("a Job the proxy does not control was deleted")
	}
	if have["ours-and-older"] {
		t.Error("an older check of this proxy was kept")
	}
}

func TestJobChecker_RequiredStartsAFreshCheckAtTheRetry(t *testing.T) {
	for _, policy := range []synapsev1alpha1.ConfigCheckPolicy{synapsev1alpha1.ConfigCheckRequired, synapsev1alpha1.ConfigCheckIfPossible} {
		t.Run(string(policy), func(t *testing.T) {
			e := newJobCheckerEnv(t)
			e.in.Policy = policy
			e.check()
			first := e.job()
			e.pod(first, corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 2}})

			// Soon after: the same Job, with its verdict. No new Job each time
			// the Job it deleted is seen to be gone.
			e.now = e.now.Add(time.Minute)
			if res := e.check(); res.State != checkNotRun {
				t.Fatalf("verdict is %v, want not run", res.State)
			}
			if e.job().UID != first.UID || e.job().Name != first.Name {
				t.Fatal("the Job was replaced before the retry")
			}

			// At the retry.
			e.now = e.now.Add(checkNotRunRetry)
			e.dropPods()
			res := e.check()
			if policy == synapsev1alpha1.ConfigCheckIfPossible {
				if e.jobExists() && res.State == checkPending {
					t.Error("a check that was let through was run again")
				}
				return
			}
			if res.State != checkPending {
				t.Fatalf("the retry gives %v, want pending", res.State)
			}
			if !e.jobExists() {
				t.Fatal("no Job for the retry")
			}
		})
	}
}

// A Job of the same name has the same label on its pods. The pod of the Job
// it replaced is not its pod.
func TestJobChecker_IgnoresThePodOfAJobItReplaced(t *testing.T) {
	e := newJobCheckerEnv(t)
	e.in.Policy = synapsev1alpha1.ConfigCheckRequired
	e.check()
	old := e.job()
	e.pod(old, corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 2}})

	e.now = e.now.Add(checkNotRunRetry)
	if res := e.check(); res.State != checkPending {
		t.Fatalf("the retry gives %v, want pending", res.State)
	}
	// The pod is still there: the garbage collector is not quick.
	if res := e.check(); res.State != checkPending {
		t.Fatalf("the new Job is given the verdict %v by a pod of the old one", res.State)
	}
}

// A Job of the check's name without the check's labels is not in the cache
// the operator reads through: Get says it is not there, and Create says it is.
func TestJobChecker_ASameNameJobTheCacheCannotSee(t *testing.T) {
	e := newJobCheckerEnv(t)
	hidden := func(name string, obj client.Object) bool {
		j, ok := obj.(*batchv1.Job)
		return ok && j.Labels[proxyPartLabel] != proxyPartCheck
	}
	e.jc.Reader = e.c
	e.jc.Client = interceptor.NewClient(e.c.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if hidden(key.Name, obj) {
				return apierrors.NewNotFound(batchv1.Resource("jobs"), key.Name)
			}
			return nil
		},
	})
	unlabelled := func(j *batchv1.Job) { j.Labels = nil }

	t.Run("not controlled", func(t *testing.T) {
		e.plant(func(j *batchv1.Job) { unlabelled(j); j.OwnerReferences = nil })
		res := e.check()
		if res.State != checkNotRun {
			t.Fatalf("verdict is %v, want not run", res.State)
		}
		if !e.jobExists() {
			t.Error("a Job the proxy does not control was deleted")
		}
	})
}

func TestJobChecker_AnOwnJobTheCacheCannotSeeIsReplaced(t *testing.T) {
	e := newJobCheckerEnv(t)
	e.jc.Reader = e.c
	e.jc.Client = interceptor.NewClient(e.c.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*batchv1.Job); ok {
				return apierrors.NewNotFound(batchv1.Resource("jobs"), key.Name)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	e.plant(func(j *batchv1.Job) { j.Labels = nil; j.Annotations = map[string]string{checkKeyAnnotation: "other"} })
	res := e.check()
	if res.State != checkPending {
		t.Fatalf("verdict is %v, want pending", res.State)
	}
	if got := e.job().Annotations[checkKeyAnnotation]; got != e.in.Key() {
		t.Errorf("the Job that is there has key %q, want %q", got, e.in.Key())
	}
}

func TestJobChecker_ScopesDoNotReplaceEachOther(t *testing.T) {
	e := newJobCheckerEnv(t)
	e.check()
	configJob := e.job()

	routes := e.in
	routes.Part = proxyPartRoutesCheck
	routes.ConfigHash = "routes"
	if _, err := e.jc.Check(e.ctx, routes); err != nil {
		t.Fatal(err)
	}
	routesJob, companion := buildCheckJob(routes)
	if routesJob.Name == configJob.Name {
		t.Fatalf("both scopes name their Job %s", routesJob.Name)
	}
	if got := routesJob.Labels[proxyPartLabel]; got != proxyPartRoutesCheck {
		t.Errorf("routes Job part = %q", got)
	}
	if got := companion.GetLabels()[proxyPartLabel]; got != proxyPartRoutesCheck {
		t.Errorf("routes companion part = %q", got)
	}
	if !e.jobExists() {
		t.Error("a routes check replaced the config check of the same owner")
	}

	// A newer config check drops the older one of its own scope only.
	e.in.ConfigHash = "newer"
	e.check()
	if err := e.c.Get(e.ctx, client.ObjectKeyFromObject(routesJob), &batchv1.Job{}); err != nil {
		t.Errorf("a config check replaced the routes check of the same owner: %v", err)
	}
	if err := e.c.Get(e.ctx, client.ObjectKeyFromObject(configJob), &batchv1.Job{}); !apierrors.IsNotFound(err) {
		t.Errorf("the older config check stands: %v", err)
	}
}

func TestCheckJobSelector_AdmitsEveryScopeAndNothingElse(t *testing.T) {
	sel := CheckJobSelector()
	for part, want := range map[string]bool{
		proxyPartCheck: true, proxyPartRoutesCheck: true, proxyPartCleanup: false, proxyPartConfig: false,
	} {
		if got := sel.Matches(labels.Set{proxyPartLabel: part}); got != want {
			t.Errorf("part %q: matches = %v, want %v", part, got, want)
		}
	}
	if sel.Matches(labels.Set{}) {
		t.Error("an unlabelled Job matches")
	}
}
