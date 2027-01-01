package controllers

import (
	"context"
	"encoding/json"
	"fmt"
	"k8s.io/client-go/util/retry"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	kptr "k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// What the operator is granted to run the SynapseAgent controller. As for the
// proxy's role, nothing generates the file and nothing in the code refers to
// it: these tests hold the two together, with the grants helpers of
// synapseproxy_rbac_test.go.
const agentRoleManifest = "../config/agent-controller/rbac.yaml"

// runAgentController starts the agent controller as whoever cfg acts as, as
// the operator registers it: on the whole cluster, or on the one namespace
// given. The returned function stops it and gives the manager's error.
func runAgentController(t *testing.T, cfg *rest.Config, namespace ...string) (stop func() error) {
	t.Helper()
	return runAgentControllerWith(t, cfg, "", namespace...)
}

// runAgentControllerWith is runAgentController where the access to Jobs has
// been looked at, and found missing what jobsMissing says.
func runAgentControllerWith(t *testing.T, cfg *rest.Config, jobsMissing string, namespace ...string) (stop func() error) {
	t.Helper()
	options := ctrl.Options{
		Scheme:                 proxyTestScheme(t),
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Controller:             config.Controller{SkipNameValidation: ptr(true)},
	}
	for _, ns := range namespace {
		options.Cache.DefaultNamespaces = map[string]cache.Config{ns: {}}
	}
	mgr, err := ctrl.NewManager(cfg, options)
	if err != nil {
		t.Fatal(err)
	}
	if err := SetupAgentControllers(mgr, "", jobsMissing, ""); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- mgr.Start(ctx) }()
	var once sync.Once
	var stopErr error
	stop = func() error {
		once.Do(func() {
			cancel()
			stopErr = <-stopped
		})
		return stopErr
	}
	t.Cleanup(func() { _ = stop() })
	return stop
}

// agentStory takes one SynapseAgent through everything the controller does
// for it. The test plays the rest of the cluster: the user, the DaemonSet
// controller. Each step ends by waiting for what the controller owes in
// return.
type agentStory struct {
	t        *testing.T
	ctx      context.Context
	k8s      client.Client
	ns       string
	operator *asked
	// noJobs is a story where the operator may not use Jobs.
	noJobs bool
}

func newAgentStory(t *testing.T, admin client.Client, operator *asked) *agentStory {
	return &agentStory{
		t: t, ctx: context.Background(), k8s: admin, operator: operator,
		ns: fmt.Sprintf("agent-rbac-%d", rbacTestRuns.Add(1)),
	}
}

// wait polls until done returns "", and reports true; or until the operator
// has been refused something, and reports false.
func (s *agentStory) wait(what string, done func() string) bool {
	s.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		if len(s.operator.refusals()) > 0 {
			return false
		}
		reason := done()
		if reason == "" {
			return true
		}
		if time.Now().After(deadline) {
			s.t.Fatalf("%s: %s", what, reason)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (s *agentStory) create(obj client.Object) {
	s.t.Helper()
	if err := s.k8s.Create(s.ctx, obj); err != nil {
		s.t.Fatalf("create %T %s: %v", obj, obj.GetName(), err)
	}
}

// events counts the events of one reason about the agent, repeats included.
func (s *agentStory) events(reason string) int32 {
	s.t.Helper()
	var list corev1.EventList
	if err := s.k8s.List(s.ctx, &list, client.InNamespace(s.ns)); err != nil {
		s.t.Fatal(err)
	}
	var n int32
	for _, e := range list.Items {
		if e.InvolvedObject.Kind == "SynapseAgent" && e.InvolvedObject.Name == "edge" && e.Reason == reason {
			n += max(e.Count, 1)
		}
	}
	return n
}

// run reports whether the story reached its end. It stops early, with false,
// as soon as the operator is refused anything.
func (s *agentStory) run() bool {
	s.t.Helper()
	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: s.ns, Name: name} }
	get := func(name string, into client.Object) string {
		if err := s.k8s.Get(s.ctx, key(name), into); err != nil {
			return err.Error()
		}
		return ""
	}
	s.create(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: s.ns}})
	playKubelet(s.t, s.k8s, s.ctx, s.ns)

	// What HOME_NET is made of.
	node := testNode(fmt.Sprintf("%s-node", s.ns), "192.0.2.211", "198.51.100.0/24")
	status := node.Status
	s.create(node)
	s.t.Cleanup(func() { _ = s.k8s.Delete(context.Background(), node) })
	changeStatus(s.t, s.k8s, node, func() { node.Status = status })
	s.create(&corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Namespace: s.ns, Name: "lb"},
		Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeLoadBalancer, Ports: []corev1.ServicePort{{Port: 80}},
			ExternalIPs: []string{"203.0.113.88"}},
	})

	// The API key is not there yet: the agent says so.
	agent := &synapsev1alpha1.SynapseAgent{
		ObjectMeta: metav1.ObjectMeta{Namespace: s.ns, Name: "edge"},
		Spec:       synapsev1alpha1.SynapseAgentSpec{Image: "example.test/synapse:1.0.0"},
	}
	withAPIKey(&agent.Spec)
	s.create(agent)
	if !s.wait("a missing API key Secret is reported", func() string {
		if reason := get("edge", agent); reason != "" {
			return reason
		}
		if c := meta.FindStatusCondition(agent.Status.Conditions, ConditionReady); c == nil || c.Reason != ReasonConfigInvalid {
			return fmt.Sprintf("Ready is %+v", c)
		}
		return ""
	}) {
		return false
	}

	// Its arrival renders the configuration and applies everything.
	s.create(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: s.ns, Name: "creds"},
		Data: map[string][]byte{"API_KEY": []byte("k-1")}})
	configHas := func(want string) func() string {
		return func() string {
			var cfg corev1.Secret
			if reason := get("edge-config", &cfg); reason != "" {
				return reason
			}
			if !strings.Contains(string(cfg.Data[agentConfigKey]), want) {
				return "the configuration lacks " + want
			}
			return ""
		}
	}
	if !s.wait("the agent is applied", func() string {
		var ds appsv1.DaemonSet
		var sa corev1.ServiceAccount
		for name, obj := range map[string]client.Object{"edge": &ds, "edge-config": &corev1.Secret{}} {
			if reason := get(name, obj); reason != "" {
				return reason
			}
		}
		if reason := get("edge", &sa); reason != "" {
			return reason
		}
		return configHas("k-1")()
	}) {
		return false
	}

	// Rule sources are read from ConfigMaps and Secrets of the user's.
	s.create(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: s.ns, Name: "rules"},
		Data: map[string]string{"web.rules": "from-cm"}})
	s.create(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: s.ns, Name: "secret-rules"},
		Data: map[string][]byte{"s.rules": []byte("from-secret")}})
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := s.k8s.Get(s.ctx, key("edge"), agent); err != nil {
			return err
		}
		agent.Spec.IDS = &synapsev1alpha1.AgentIDSSpec{Rules: []synapsev1alpha1.AgentIDSRuleSource{
			fromConfigMap("rules"), fromSecret("secret-rules")}}
		return s.k8s.Update(s.ctx, agent)
	}); err != nil {
		s.t.Fatal(err)
	}
	if !s.wait("the rule sources are copied", func() string {
		var cfg corev1.Secret
		if reason := get("edge-config", &cfg); reason != "" {
			return reason
		}
		var got []string
		for _, k := range ruleKeys(&cfg) {
			got = append(got, string(cfg.Data[k]))
		}
		slices.Sort(got)
		if !slices.Equal(got, []string{"from-cm", "from-secret"}) {
			return fmt.Sprintf("rule files hold %q", got)
		}
		return ""
	}) {
		return false
	}

	// A rotated key is written to the Secret it was applied to, and rolls the
	// pods: the DaemonSet's template changes with it.
	var creds corev1.Secret
	var ds appsv1.DaemonSet
	if reason := get("creds", &creds); reason != "" {
		s.t.Fatal(reason)
	}
	if reason := get("edge", &ds); reason != "" {
		s.t.Fatal(reason)
	}
	rolled := ds.Generation
	change(s.t, s.k8s, &creds, func() { creds.Data["API_KEY"] = []byte("k-2") })
	if !s.wait("a rotated API key is re-rendered, and rolls the pods", func() string {
		if reason := configHas("k-2")(); reason != "" {
			return reason
		}
		if reason := get("edge", &ds); reason != "" {
			return reason
		}
		if ds.Generation <= rolled {
			return "the DaemonSet's template is the one it was"
		}
		return ""
	}) {
		return false
	}

	// The DaemonSet controller reports, and the agent follows. The same
	// state twice over is the same event twice over.
	setStatus := func(updated int32) {
		var ds appsv1.DaemonSet
		if err := s.k8s.Get(s.ctx, key("edge"), &ds); err != nil {
			s.t.Fatal(err)
		}
		changeStatus(s.t, s.k8s, &ds, func() {
			ds.Status = appsv1.DaemonSetStatus{ObservedGeneration: ds.Generation, DesiredNumberScheduled: 2,
				CurrentNumberScheduled: 2, UpdatedNumberScheduled: updated, NumberReady: 2, NumberAvailable: 2}
		})
	}
	readyIs := func(status metav1.ConditionStatus, reason string) func() string {
		return func() string {
			if r := get("edge", agent); r != "" {
				return r
			}
			if c := meta.FindStatusCondition(agent.Status.Conditions, ConditionReady); c == nil || c.Status != status || c.Reason != reason {
				return fmt.Sprintf("Ready is %+v", c)
			}
			return ""
		}
	}
	for round := 0; round < 2; round++ {
		setStatus(2)
		if !s.wait("a settled DaemonSet is Ready", readyIs(metav1.ConditionTrue, ReasonApplied)) {
			return false
		}
		setStatus(1)
		if !s.wait("a DaemonSet that stops being updated is rolling out", readyIs(metav1.ConditionFalse, ReasonRollingOut)) {
			return false
		}
	}
	if !s.wait("the events are raised, and repeated", func() string {
		switch {
		case s.events(ReasonConfigInvalid) == 0:
			return "no event about the missing key"
		case s.events(ReasonApplied) < 2:
			return "the event about the settled DaemonSet was not repeated"
		case s.events(ReasonRollingOut) < 2:
			return "the event about the rollout was not repeated"
		}
		return ""
	}) {
		return false
	}

	// An agent that asks for its baseline file to go holds a finalizer, and a
	// delete waits for the node it ran on.
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := s.k8s.Get(s.ctx, key("edge"), agent); err != nil {
			return err
		}
		agent.Spec.EastWest = &synapsev1alpha1.AgentEastWestSpec{Baseline: &synapsev1alpha1.EdgeBaselineSpec{Enabled: true, RemoveOnDelete: true}}
		return s.k8s.Update(s.ctx, agent)
	}); err != nil {
		s.t.Fatal(err)
	}
	if s.noJobs {
		return s.wait("an agent is not held when no Job could release it", func() string {
			if s.events(ReasonBaselineCleanupUnavailable) == 0 {
				return "no event that the cleanup is unavailable"
			}
			if reason := get("edge", agent); reason != "" {
				return reason
			}
			if hasFinalizer(agent) {
				return "the agent holds the finalizer"
			}
			return ""
		})
	}
	if !s.wait("an agent that asks for the cleanup holds the finalizer", func() string {
		if reason := get("edge", agent); reason != "" {
			return reason
		}
		if !hasFinalizer(agent) {
			return fmt.Sprintf("finalizers are %v", agent.Finalizers)
		}
		return ""
	}) {
		return false
	}
	s.create(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: s.ns, Name: "edge-pod", Labels: agentSelector(agent)},
		Spec:       corev1.PodSpec{NodeName: "worker-1", Containers: []corev1.Container{{Name: "synapse", Image: "example.test/synapse:1.0.0"}}},
	})
	if err := s.k8s.Delete(s.ctx, agent); err != nil {
		s.t.Fatal(err)
	}
	played := false
	return s.wait("the delete stops the agent, waits for the node, then the agent goes", func() string {
		var ds appsv1.DaemonSet
		if err := s.k8s.Get(s.ctx, key("edge"), &ds); err == nil {
			return "the agent's DaemonSet is still there"
		} else if !apierrors.IsNotFound(err) {
			return err.Error()
		}
		// No garbage collector here: the agent's pod goes when its DaemonSet has.
		if err := s.k8s.Delete(s.ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: s.ns, Name: "edge-pod"}}, client.GracePeriodSeconds(0)); client.IgnoreNotFound(err) != nil {
			return err.Error()
		}
		var jobs batchv1.JobList
		if err := s.k8s.List(s.ctx, &jobs, client.InNamespace(s.ns), client.MatchingLabels{proxyPartLabel: proxyPartCleanup}); err != nil {
			return err.Error()
		}
		if len(jobs.Items) == 1 && !played {
			job := &jobs.Items[0]
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Namespace: s.ns, Name: job.Name + "-pod", Labels: map[string]string{jobNameLabel: job.Name, jobControllerUIDLabel: string(job.UID)}},
				Spec:       corev1.PodSpec{NodeName: "worker-1", Containers: []corev1.Container{{Name: "cleanup", Image: "example.test/busybox:1"}}},
			}
			s.create(pod)
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "cleanup", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}}}}
			if err := s.k8s.Status().Update(s.ctx, pod); err != nil {
				s.t.Fatal(err)
			}
			played = true
		}
		if err := s.k8s.Get(s.ctx, key("edge"), &synapsev1alpha1.SynapseAgent{}); !apierrors.IsNotFound(err) {
			return fmt.Sprintf("the agent is still there: %v", err)
		}
		if s.events(ReasonBaselineRemoved) == 0 {
			return "no event about the removed baseline"
		}
		return ""
	})
}

// The role is handed to the ServiceAccount the operator runs as.
func TestAgentRole_IsBoundToTheOperator(t *testing.T) {
	role, binding := loadRole(t, agentRoleManifest)
	var operator corev1.ServiceAccount
	if err := json.Unmarshal(readManifest(t, operatorRoleManifest)["ServiceAccount"], &operator); err != nil {
		t.Fatalf("%s: ServiceAccount: %v", operatorRoleManifest, err)
	}
	if got, want := binding.RoleRef, (rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: role.Name}); got != want {
		t.Errorf("the binding refers to %+v, want %+v", got, want)
	}
	want := []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: operator.Namespace, Name: operator.Name}}
	if !slices.Equal(binding.Subjects, want) {
		t.Errorf("the binding is to %+v, want the operator's ServiceAccount %+v", binding.Subjects, want)
	}
}

// Holding the role and nothing else, the operator is refused nothing; and
// there is nothing it may read that it does not.
func TestAgentRole_IsEnoughToRunAnAgent(t *testing.T) {
	role, _ := loadRole(t, agentRoleManifest)
	own, binding := ownCopy(t, role)
	admin := rbacAdmin(t)
	cfg, operator := operatorHolding(t, admin, own, binding)
	stop := runAgentController(t, cfg)

	finished := newAgentStory(t, admin, operator).run()
	if err := stop(); err != nil {
		t.Errorf("manager: %v", err)
	}
	if got := operator.refusals(); len(got) > 0 {
		t.Fatalf("the operator was refused:\n  %s", strings.Join(got, "\n  "))
	}
	if !finished {
		t.Fatal("the story stopped early")
	}
	for _, g := range grantsOf(t, role) {
		if g.verb == readGrant && !operator.didRead(g) {
			t.Errorf("the operator may %s and never did", g)
		}
	}
}

// A check made again under the same name can find the candidate of the Job it
// replaced. The role grants no delete on Secrets: garbage collection removes
// that one, and the operator waits for it.
func TestAgentRole_AStaleCandidateIsLeftToGarbageCollection(t *testing.T) {
	role, _ := loadRole(t, agentRoleManifest)
	own, binding := ownCopy(t, role)
	cfg, operator := operatorHolding(t, rbacAdmin(t), own, binding)
	as, err := client.New(cfg, client.Options{Scheme: proxyTestScheme(t)})
	if err != nil {
		t.Fatal(err)
	}
	e := newAgentEnv(t)
	e.agents.Client = as
	e.agents.Checker = &jobChecker{Client: as, Reader: as}
	a := e.agent()
	e.reconcile(a)
	job := e.onlyCheckJob()
	stale := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: job.Name, Namespace: e.ns,
			Labels:          map[string]string{proxyPartLabel: proxyPartCheck, checkForLabel: a.Name},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: job.Name, UID: "gone", Controller: kptr.To(true)}},
		},
		Data: map[string][]byte{agentConfigKey: []byte("stale")},
	}
	e.create(stale)

	_, err = e.agents.Reconcile(e.ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(a)})
	if got := operator.refusals(); err != nil || len(got) > 0 {
		t.Fatalf("with a stale candidate the operator fails with %v, refused:\n  %s", err, strings.Join(got, "\n  "))
	}
	var got corev1.Secret
	if !e.get(job.Name, &got) || got.UID != stale.UID || got.ResourceVersion != stale.ResourceVersion {
		t.Fatalf("the stale candidate was touched: %+v", got.ObjectMeta)
	}

	collectGarbage(t, e.k8s, e.ns)
	e.reconcile(a)
	var candidate corev1.Secret
	if !e.get(job.Name, &candidate) || !metav1.IsControlledBy(&candidate, &job) {
		t.Errorf("no candidate of the check's own after the stale one went: %+v", candidate.ObjectMeta)
	}
}

// Each write the role grants is one the controller makes: with any one of
// them taken away, the story cannot end, and the only thing the operator is
// refused is that.
//
// The reads are not tried one by one: an informer refused a read keeps
// retrying, and a manager that cannot read a resource it indexes never
// finishes starting. They are checked by IsEnough, which fails on a missing
// one and on one never used.
func TestAgentRole_GrantsNoWriteItDoesNotUse(t *testing.T) {
	if testing.Short() {
		t.Skip("starts the controller once for every grant")
	}
	role, _ := loadRole(t, agentRoleManifest)
	admin := rbacAdmin(t)
	grants := grantsOf(t, role)
	for i, without := range grants {
		if without.verb == readGrant {
			continue
		}
		t.Run(without.String(), func(t *testing.T) {
			name := fmt.Sprintf("agent-role-%d", rbacTestRuns.Add(1))
			rest := slices.Delete(slices.Clone(grants), i, i+1)
			cfg, operator := operatorHolding(t, admin, roleOf(name, rest), bindingOf(name), without)
			// On the story's namespace only, so that what is refused is
			// refused for this agent and not for one another test left.
			story := newAgentStory(t, admin, operator)
			stop := runAgentController(t, cfg, story.ns)
			finished := story.run()
			if err := stop(); err != nil {
				t.Errorf("manager: %v", err)
			}
			if finished {
				t.Errorf("the operator did everything it does for an agent without being allowed to %s", without)
			}
			// With one grant gone, that grant is all it can be refused for.
			// The finalizers one is the exception: it is asked for when an
			// owned object is created, whichever object that is.
			resource, subresource, _ := strings.Cut(without.resource, "/")
			for _, refused := range operator.refusals() {
				t.Log("refused: " + refused)
				switch {
				case !strings.Contains(refused, "/"+story.ns+"/"):
					t.Errorf("refused %s, which is not this story's", refused)
				case subresource == "finalizers":
				case !strings.Contains(refused+"/", "/"+resource+"/") || !strings.HasSuffix(refused, subresource):
					t.Errorf("refused %s, which is not about %s", refused, without)
				}
			}
		})
	}
}

// A role that predates the configuration check has no rule for Jobs. An
// operator that registered a watch on them would not start: its cache of
// Jobs would never fill, and the manager would stop with every controller.
// It looks first, applies configurations unchecked, and says why.
func TestAgentRole_WithoutJobsConfigurationsAreAppliedUnchecked(t *testing.T) {
	role, _ := loadRole(t, agentRoleManifest)
	admin := rbacAdmin(t)
	var older []grant
	for _, g := range grantsOf(t, role) {
		if g.group != "batch" || g.resource != "jobs" {
			older = append(older, g)
		}
	}
	name := fmt.Sprintf("agent-role-%d", rbacTestRuns.Add(1))
	cfg, operator := operatorHolding(t, admin, roleOf(name, older), bindingOf(name),
		grant{"batch", "jobs", readGrant}, grant{"batch", "jobs", "create"}, grant{"batch", "jobs", "delete"})
	as, err := client.New(cfg, client.Options{Scheme: proxyTestScheme(t)})
	if err != nil {
		t.Fatal(err)
	}
	missing, err := CheckJobAccess(context.Background(), as, "")
	if err != nil {
		t.Fatal(err)
	}
	if missing == "" {
		t.Fatal("an operator with no rule for Jobs is found to have them")
	}

	story := newAgentStory(t, admin, operator)
	story.noJobs = true
	stop := runAgentControllerWith(t, cfg, missing, story.ns)
	finished := story.run()
	if err := stop(); err != nil {
		t.Errorf("manager: %v", err)
	}
	if got := operator.refusals(); len(got) > 0 {
		t.Errorf("the operator was refused:\n  %s", strings.Join(got, "\n  "))
	}
	if !finished {
		t.Error("the story stopped early")
	}
	var jobs batchv1.JobList
	if err := admin.List(context.Background(), &jobs, client.InNamespace(story.ns)); err != nil {
		t.Fatal(err)
	}
	if len(jobs.Items) > 0 {
		t.Errorf("%d Jobs were made by an operator that may not make them", len(jobs.Items))
	}
}
