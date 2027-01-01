//go:build e2e

package e2e

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

const reasonPaused = "Paused"

// agentUnwritten reports "" when the agent has no config Secret, ServiceAccount
// or DaemonSet.
func (c *cluster) agentUnwritten(name string) string {
	for _, o := range []struct {
		name string
		obj  client.Object
	}{
		{name + "-config", &corev1.Secret{}},
		{name, &corev1.ServiceAccount{}},
		{name, &appsv1.DaemonSet{}},
	} {
		if err := c.k8s.Get(c.ctx, c.agentKey(o.name), o.obj); !apierrors.IsNotFound(err) {
			return fmt.Sprintf("%T %s was written (%v)", o.obj, o.name, err)
		}
	}
	return ""
}

// holdsFor20s fails as soon as check reports something within 20 seconds: a hold
// seen once may only be one not yet undone.
func holdsFor20s(t *testing.T, check func() string) {
	t.Helper()
	for i := 0; i < 20; i++ {
		if reason := check(); reason != "" {
			t.Fatal(reason)
		}
		time.Sleep(time.Second)
	}
}

func (c *cluster) agentCheckJobs(t *testing.T, name string) []batchv1.Job {
	t.Helper()
	var jobs batchv1.JobList
	if err := c.k8s.List(c.ctx, &jobs, client.InNamespace(agentNamespace), client.MatchingLabels{checkForLabel: name}); err != nil {
		t.Fatal(err)
	}
	return jobs.Items
}

func jobUIDs(jobs []batchv1.Job) []types.UID {
	var uids []types.UID
	for _, j := range jobs {
		uids = append(uids, j.UID)
	}
	slices.Sort(uids)
	return uids
}

// agentSnapshot identifies what runs of an agent: its config Secret as last
// written, its DaemonSet's spec and its pods.
func (c *cluster) agentSnapshot(name string) (string, error) {
	var secret corev1.Secret
	if err := c.k8s.Get(c.ctx, c.agentKey(name+"-config"), &secret); err != nil {
		return "", err
	}
	ds, err := c.agentDaemonSet(name)
	if err != nil {
		return "", err
	}
	var pods corev1.PodList
	if err := c.k8s.List(c.ctx, &pods, client.InNamespace(agentNamespace), client.MatchingLabels{agentLabelKey: name}); err != nil {
		return "", err
	}
	var uids []string
	for _, p := range pods.Items {
		uids = append(uids, string(p.UID))
	}
	slices.Sort(uids)
	return fmt.Sprintf("Secret %s at %s, DaemonSet %s generation %d, pods %v",
		secret.UID, secret.ResourceVersion, ds.UID, ds.Generation, uids), nil
}

// A paused agent is checked and nothing of it is written; unpausing applies it
// without a second check; pausing it again leaves what runs as it is.
func TestAgentPaused(t *testing.T) {
	c := newCluster(t)
	c.freshAgentNamespace(t)
	name := "paused-agent"
	c.newAgent(t, name, func(s *synapsev1alpha1.SynapseAgentSpec) { s.Paused = true })

	eventually(t, afterASync, "the check passes", func() string {
		if r, err := c.agentVerdict(name); err != nil || r != synapsev1alpha1.ConfigCheckPassed {
			return fmt.Sprintf("status.configCheck.result is %q (%v)", r, err)
		}
		return ""
	})
	eventually(t, soon, "the agent's config is valid", func() string {
		return c.agentCondition(name, conditionConfigValid, metav1.ConditionTrue, reasonRendered)
	})
	eventually(t, soon, "the agent is paused", func() string {
		return c.agentCondition(name, conditionReady, metav1.ConditionFalse, reasonPaused)
	})
	eventually(t, soon, "the pause is an event", func() string {
		return c.agentEvent(name, corev1.EventTypeNormal, reasonPaused)
	})
	eventually(t, soon, "the check Job has succeeded", func() string {
		jobs := c.agentCheckJobs(t, name)
		if len(jobs) != 1 || jobs[0].Status.Succeeded == 0 {
			return fmt.Sprintf("want 1 succeeded check Job, have %d", len(jobs))
		}
		return ""
	})
	holdsFor20s(t, func() string { return c.agentUnwritten(name) })

	paused, err := c.getAgent(name)
	if err != nil {
		t.Fatal(err)
	}
	verdict := *paused.Status.ConfigCheck
	jobs := jobUIDs(c.agentCheckJobs(t, name))

	if err := retryUpdateAgent(t, c, name, func(s *synapsev1alpha1.SynapseAgentSpec) { s.Paused = false }); err != nil {
		t.Fatal(err)
	}
	eventually(t, afterASync, "the unpaused agent is applied", func() string {
		for key, obj := range map[string]client.Object{name + "-config": &corev1.Secret{}, name: &corev1.ServiceAccount{}} {
			if err := c.k8s.Get(c.ctx, c.agentKey(key), obj); err != nil {
				return err.Error()
			}
		}
		if _, err := c.agentDaemonSet(name); err != nil {
			return err.Error()
		}
		return ""
	})
	eventually(t, soon, "the status is of the unpaused spec", func() string {
		return c.agentCondition(name, conditionConfigValid, metav1.ConditionTrue, reasonRendered)
	})
	a, err := c.getAgent(name)
	if err != nil {
		t.Fatal(err)
	}
	if got := a.Status.ConfigCheck; got == nil || *got != verdict {
		t.Errorf("unpausing changed the verdict from %+v to %+v", verdict, got)
	}
	if got := jobUIDs(c.agentCheckJobs(t, name)); !slices.Equal(got, jobs) {
		t.Errorf("unpausing changed the check Jobs from %v to %v", jobs, got)
	}

	eventually(t, afterASync, "an agent pod is on the node", func() string { return c.agentPodOnNode(name) })
	running, err := c.agentSnapshot(name)
	if err != nil {
		t.Fatal(err)
	}
	unchanged := func() string {
		if got, err := c.agentSnapshot(name); err != nil || got != running {
			return fmt.Sprintf("the paused agent changed from %q to %q (%v)", running, got, err)
		}
		return ""
	}

	if err := retryUpdateAgent(t, c, name, func(s *synapsev1alpha1.SynapseAgentSpec) { s.Paused = true }); err != nil {
		t.Fatal(err)
	}
	eventually(t, soon, "the running agent is paused", func() string {
		return c.agentCondition(name, conditionReady, metav1.ConditionFalse, reasonPaused)
	})
	// A setting that restarts the pods, so the change is checked.
	if err := retryUpdateAgent(t, c, name, func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.Logging = &synapsev1alpha1.AgentLoggingSpec{Level: "debug"}
	}); err != nil {
		t.Fatal(err)
	}
	eventually(t, afterASync, "the new config is checked", func() string {
		a, err := c.getAgent(name)
		if err != nil {
			return err.Error()
		}
		if got := a.Status.ConfigCheck; got == nil || got.Hash == verdict.Hash || got.Result != synapsev1alpha1.ConfigCheckPassed {
			return fmt.Sprintf("status.configCheck is %+v", got)
		}
		return c.agentCondition(name, conditionReady, metav1.ConditionFalse, reasonPaused)
	})
	holdsFor20s(t, unchanged)
}

// A configuration that is refused, or that cannot be checked, is held while
// paused and nothing is written.
func TestAgentPausedHoldsBadConfig(t *testing.T) {
	c := newCluster(t)
	c.freshAgentNamespace(t)
	refused, unchecked := "paused-refused", "paused-unchecked"
	bad := func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.Paused = true
		s.Config = &runtime.RawExtension{Raw: []byte(`{"east_west":{"detections":{"enabled":"maybe"}}}`)}
	}
	c.newAgent(t, refused, bad)
	// The check pod cannot mirror an emptyDir, so a refusal is no verdict.
	// IfPossible, the default, would apply such a config if it were not paused.
	c.newAgent(t, unchecked, func(s *synapsev1alpha1.SynapseAgentSpec) {
		bad(s)
		s.Volumes = []corev1.Volume{{Name: "scratch", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}}
		s.VolumeMounts = []corev1.VolumeMount{{Name: "scratch", MountPath: "/srv/scratch"}}
	})
	unwritten := func() string {
		return c.agentUnwritten(refused) + c.agentUnwritten(unchecked)
	}

	eventually(t, afterASync, "the refusal is reported", func() string {
		return c.agentCondition(refused, conditionConfigValid, metav1.ConditionFalse, reasonCheckFailed)
	})
	eventually(t, soon, "the refused agent is not ready", func() string {
		return c.agentCondition(refused, conditionReady, metav1.ConditionFalse, reasonConfigInvalid)
	})
	eventually(t, afterASync, "the check that cannot run is reported", func() string {
		// An apply would end the wait: say so rather than time out.
		if reason := c.agentUnwritten(unchecked); reason != "" {
			t.Fatal(reason)
		}
		return c.agentCondition(unchecked, conditionConfigValid, metav1.ConditionUnknown, reasonCheckNotRun)
	})
	eventually(t, soon, "the unchecked agent is not ready", func() string {
		return c.agentCondition(unchecked, conditionReady, metav1.ConditionFalse, reasonCheckNotRun)
	})
	a, err := c.getAgent(unchecked)
	if err != nil {
		t.Fatal(err)
	}
	if msg := meta.FindStatusCondition(a.Status.Conditions, conditionConfigValid).Message; !strings.Contains(msg, "spec.paused holds it") {
		t.Errorf("the hold says %q, want it to name spec.paused", msg)
	}
	if a.Status.ConfigCheck != nil {
		t.Errorf("a check that did not run recorded %+v", a.Status.ConfigCheck)
	}
	holdsFor20s(t, unwritten)
}
