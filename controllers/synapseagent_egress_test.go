package controllers

import (
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

func egressIDS(on bool) func(*synapsev1alpha1.SynapseAgentSpec) {
	return func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.IDS = &synapsev1alpha1.AgentIDSSpec{Egress: on}
	}
}

// wantEgressEnv checks SYNAPSE_EGRESS_IDS. Synapse reads only whether it is
// set, so an off switch must leave it out.
func wantEgressEnv(t *testing.T, what string, env []corev1.EnvVar, on bool) {
	t.Helper()
	var values []string
	for _, v := range env {
		if v.Name == "SYNAPSE_EGRESS_IDS" {
			values = append(values, v.Value)
		}
	}
	switch {
	case on && (len(values) != 1 || values[0] != "1"):
		t.Errorf("%s: SYNAPSE_EGRESS_IDS = %q, want one \"1\"", what, values)
	case !on && len(values) != 0:
		t.Errorf("%s: SYNAPSE_EGRESS_IDS = %q, want it absent", what, values)
	}
}

func TestAgentDaemonSet_EgressIDSEnv(t *testing.T) {
	cases := map[string]struct {
		spec func(*synapsev1alpha1.SynapseAgentSpec)
		on   bool
	}{
		"no ids":     {func(*synapsev1alpha1.SynapseAgentSpec) {}, false},
		"egress off": {egressIDS(false), false},
		"egress on":  {egressIDS(true), true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			d := buildAgentDaemonSet(nodeAgent(tc.spec), "rh")
			wantEgressEnv(t, "agent container", agentContainer(t, d).Env, tc.on)
		})
	}
}

// The hash keys the check verdict, so an agent without egress IDS keeps the
// one it had.
func TestAgentCheckInput_EgressIDSInConfigHash(t *testing.T) {
	off := "rh/" + checkMountsHash(nil, nil, nil)
	cases := map[string]struct {
		spec func(*synapsev1alpha1.SynapseAgentSpec)
		want string
	}{
		"no ids":     {func(*synapsev1alpha1.SynapseAgentSpec) {}, off},
		"egress off": {egressIDS(false), off},
		"egress on":  {egressIDS(true), off + "/SYNAPSE_EGRESS_IDS"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			in := agentCheckInput(nodeAgent(tc.spec), "rh", "", synapsev1alpha1.ConfigCheckPolicy(""), nil)
			if in.ConfigHash != tc.want {
				t.Errorf("ConfigHash = %q, want %q", in.ConfigHash, tc.want)
			}
		})
	}
}

func TestAgent_EgressIDSReachesTheCheckAndRollsThePods(t *testing.T) {
	e := newAgentEnv(t)
	e.withChecker(time.Now)
	a := e.running()
	job := e.onlyCheckJob()
	wantEgressEnv(t, "check pod", job.Spec.Template.Spec.Containers[0].Env, false)
	e.ran(job, 0, "")
	e.reconcile(a)
	wantEgressEnv(t, "agent container", agentContainer(t, e.daemonSet()).Env, false)
	e.dropPods()

	for _, on := range []bool{true, false} {
		e.edit(a, egressIDS(on))
		e.reconcile(a)
		// The toggle needs its own check: the environment is part of what is
		// checked.
		var checked bool
		for _, job := range e.checkJobs() {
			env := job.Spec.Template.Spec.Containers[0].Env
			set := slices.ContainsFunc(env, func(v corev1.EnvVar) bool { return v.Name == "SYNAPSE_EGRESS_IDS" })
			if set == on && job.DeletionTimestamp == nil {
				wantEgressEnv(t, "check pod", env, on)
				e.ran(job, 0, "")
				checked = true
			}
		}
		if !checked {
			t.Fatalf("no check Job for egress %t", on)
		}
		e.reconcile(a)
		e.dropPods()
		wantEgressEnv(t, "agent container", agentContainer(t, e.daemonSet()).Env, on)
	}
}

func TestAgent_EgressIDSAppliedCondition(t *testing.T) {
	interfaces := agentRawConfig(`{"network": {"interfaces": [{"name": "eth0"}]}}`)
	with := func(mutate ...func(*synapsev1alpha1.SynapseAgentSpec)) func(*synapsev1alpha1.SynapseAgentSpec) {
		return func(s *synapsev1alpha1.SynapseAgentSpec) {
			for _, m := range mutate {
				m(s)
			}
		}
	}
	cases := []struct {
		name string
		spec func(*synapsev1alpha1.SynapseAgentSpec)
		set  bool
	}{
		{"egress with interfaces", with(egressIDS(true), interfaces), true},
		{"egress with an empty interface list", with(egressIDS(true), agentRawConfig(`{"network": {"interfaces": []}}`)), true},
		{"egress without interfaces", with(egressIDS(true)), false},
		{"egress with null interfaces", with(egressIDS(true), agentRawConfig(`{"network": {"interfaces": null}}`)), false},
		{"interfaces without egress", with(egressIDS(false), interfaces), false},
		{"interfaces without ids", with(interfaces), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newAgentEnv(t)
			a := e.running(tc.spec)
			wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
			if !tc.set {
				if c := meta.FindStatusCondition(a.Status.Conditions, ConditionEgressIDSApplied); c != nil {
					t.Fatalf("unexpected %s condition: %+v", ConditionEgressIDSApplied, c)
				}
				return
			}
			c := wantAgentCondition(t, a, ConditionEgressIDSApplied, metav1.ConditionFalse, ReasonNetworkInterfacesSet)
			if !strings.Contains(c.Message, "network.interfaces") || !strings.Contains(c.Message, "ids_egress") {
				t.Errorf("message %q does not say what to change", c.Message)
			}
			if !strings.Contains(c.Message, "egress-ids") || !strings.Contains(c.Message, "refuse to start") {
				t.Errorf("message %q does not say what ids_egress needs", c.Message)
			}
			wantAgentCondition(t, a, ConditionReady, metav1.ConditionFalse, ReasonRollingOut)
		})
	}
}

func TestAgent_EgressIDSAppliedConditionIsRemoved(t *testing.T) {
	e := newAgentEnv(t)
	a := e.running(egressIDS(true), agentRawConfig(`{"network": {"interfaces": []}}`))
	wantAgentCondition(t, a, ConditionEgressIDSApplied, metav1.ConditionFalse, ReasonNetworkInterfacesSet)
	e.edit(a, egressIDS(false))
	e.reconcile(a)
	if c := meta.FindStatusCondition(a.Status.Conditions, ConditionEgressIDSApplied); c != nil {
		t.Errorf("condition stayed: %+v", c)
	}
}
