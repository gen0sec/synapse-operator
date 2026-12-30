//go:build e2e

package e2e

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// The variable Synapse reads for egress IDS. Only its presence counts there.
const egressEnv = "SYNAPSE_EGRESS_IDS"

func egressValues(env []corev1.EnvVar) []string {
	var values []string
	for _, e := range env {
		if e.Name == egressEnv {
			values = append(values, e.Value)
		}
	}
	return values
}

// agentCheckEnv is the environment of the pod of each check Job of the agent,
// by the Job's name.
func (c *cluster) agentCheckEnv(t *testing.T, name string) map[string][]corev1.EnvVar {
	t.Helper()
	var jobs batchv1.JobList
	if err := c.k8s.List(c.ctx, &jobs, client.InNamespace(agentNamespace), client.MatchingLabels{checkForLabel: name}); err != nil {
		t.Fatal(err)
	}
	env := map[string][]corev1.EnvVar{}
	for _, j := range jobs.Items {
		var pods corev1.PodList
		if err := c.k8s.List(c.ctx, &pods, client.InNamespace(agentNamespace), client.MatchingLabels{"job-name": j.Name}); err != nil {
			t.Fatal(err)
		}
		for _, p := range pods.Items {
			env[j.Name] = p.Spec.Containers[0].Env
		}
	}
	return env
}

// agentRunning waits for the DaemonSet to have rolled out to a running pod
// that is none of the old ones, and returns that pod.
func (c *cluster) agentRunning(t *testing.T, name string, old ...types.UID) corev1.Pod {
	t.Helper()
	var pod corev1.Pod
	// The pods are read before the DaemonSet, so that a failure says why one
	// is not ready.
	eventually(t, afterASync, "the agent pod runs", func() string {
		var pods corev1.PodList
		if err := c.k8s.List(c.ctx, &pods, client.InNamespace(agentNamespace), client.MatchingLabels{agentLabelKey: name}); err != nil {
			return err.Error()
		}
		if len(pods.Items) != 1 {
			return fmt.Sprintf("%d agent pods", len(pods.Items))
		}
		pod = pods.Items[0]
		if slices.Contains(old, pod.UID) || pod.DeletionTimestamp != nil {
			return "the pod is still the old one"
		}
		st := pod.Status.ContainerStatuses
		if len(st) != 1 || st[0].State.Running == nil || !st[0].Ready {
			return fmt.Sprintf("the container statuses are %+v", st)
		}
		ds, err := c.agentDaemonSet(name)
		if err != nil {
			return err.Error()
		}
		if s := ds.Status; s.ObservedGeneration != ds.Generation || s.UpdatedNumberScheduled != 1 || s.NumberReady != 1 {
			return fmt.Sprintf("the DaemonSet's status is %+v at generation %d", s, ds.Generation)
		}
		return ""
	})
	return pod
}

// spec.ids.egress sets the variable on the agent and on its configuration
// check, false takes it away again and rolls the agent, and it is refused with
// the IDS off. The published image ignores the variable, so what is looked at
// is the pods, not what Synapse detects. The agent is off the host network,
// because this cluster's node cannot give a pod the shared bpffs mount, and
// the pod has to run.
func TestAgentEgressIDS(t *testing.T) {
	c := newCluster(t)
	c.freshAgentNamespace(t)
	name := "egress-agent"

	off := &synapsev1alpha1.SynapseAgent{
		ObjectMeta: metav1.ObjectMeta{Namespace: agentNamespace, Name: "egress-without-ids"},
		Spec: synapsev1alpha1.SynapseAgentSpec{
			Image: c.synapseImage,
			IDS:   &synapsev1alpha1.AgentIDSSpec{Enabled: new(bool), Egress: true},
		},
	}
	if err := c.k8s.Create(c.ctx, off); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "egress needs the IDS on") {
		t.Errorf("egress with the IDS off gave %v, want it refused", err)
	}

	enabled, hostNetwork := true, false
	c.newAgent(t, name, func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.HostNetwork = &hostNetwork
		s.IDS = &synapsev1alpha1.AgentIDSSpec{Enabled: &enabled, Egress: true}
	})
	first := c.agentRunning(t, name)
	ds, err := c.agentDaemonSet(name)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"1"}
	if got := egressValues(ds.Spec.Template.Spec.Containers[0].Env); !slices.Equal(got, want) {
		t.Errorf("with egress on, the DaemonSet has %s=%q, want %q", egressEnv, got, want)
	}
	if got := egressValues(first.Spec.Containers[0].Env); !slices.Equal(got, want) {
		t.Errorf("with egress on, the agent pod has %s=%q, want %q", egressEnv, got, want)
	}
	checks := c.agentCheckEnv(t, name)
	if len(checks) != 1 {
		t.Fatalf("the agent has %d check pods, want 1", len(checks))
	}
	for job, env := range checks {
		if got := egressValues(env); !slices.Equal(got, want) {
			t.Errorf("with egress on, the check %s has %s=%q, want %q", job, egressEnv, got, want)
		}
	}

	if err := retryUpdateAgent(t, c, name, func(s *synapsev1alpha1.SynapseAgentSpec) { s.IDS.Egress = false }); err != nil {
		t.Fatal(err)
	}
	eventually(t, afterASync, "the variable leaves the DaemonSet", func() string {
		ds, err := c.agentDaemonSet(name)
		if err != nil {
			return err.Error()
		}
		if got := egressValues(ds.Spec.Template.Spec.Containers[0].Env); got != nil {
			return fmt.Sprintf("the DaemonSet still has %s=%q", egressEnv, got)
		}
		return ""
	})
	second := c.agentRunning(t, name, first.UID)
	if got := egressValues(second.Spec.Containers[0].Env); got != nil {
		t.Errorf("with egress off, the agent pod has %s=%q", egressEnv, got)
	}
	// The switch is part of what a verdict is for, so off is checked anew.
	fresh := 0
	for job, env := range c.agentCheckEnv(t, name) {
		if _, earlier := checks[job]; earlier {
			continue
		}
		fresh++
		if got := egressValues(env); got != nil {
			t.Errorf("with egress off, the check %s has %s=%q", job, egressEnv, got)
		}
	}
	if fresh != 1 {
		t.Errorf("turning egress off ran %d new checks, want 1", fresh)
	}
}
