//go:build e2e

package e2e

import (
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

const reasonInvalidVolumes = "InvalidVolumes"

// The node's directory the Synapse agent's socket lives in, for post-TLS IDS.
const (
	runSynapse       = "/run/synapse"
	offload          = `"post_tls":{"mode":"offload","socket":"/run/synapse/ids-l7.sock"}`
	hostPathVolume   = "run-synapse"
	configMapVolume  = "lists"
	configMapMounted = "/etc/e2e-lists"
)

// idsStarted is what Synapse logs at the start when ids.enabled is true,
// whether the packet IDS then runs on XDP or on AF_PACKET.
var idsStarted = regexp.MustCompile(`thalamus_ids worker uses|thalamus IDS capture auto-resolved to AF_PACKET`)

// offloadStarted is what Synapse logs when the proxy hands its decrypted
// traffic to the agent.
var offloadStarted = regexp.MustCompile(`Thalamus post-TLS IDS: offload`)

// Under post_tls offload the proxy starts no packet IDS of its own, and a
// spec.config that turns the IDS on still gets one.
func TestProxyOffloadStartsNoIDS(t *testing.T) {
	c := newCluster(t)
	c.startCheckedProxy(t, func(s *synapsev1alpha1.SynapseProxySpec) {
		logLevel("info")(s)
		rawConfig(`{"ids":{` + offload + `}}`)(s)
	})
	eventually(t, afterASync, "the proxy becomes ready", c.ready)
	eventually(t, soon, "the proxy offloads the inspection", func() string {
		if !c.proxyLogged(t, offloadStarted) {
			return "the log has no start of the offload"
		}
		return ""
	})
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(2 * time.Second) {
		if c.proxyLogged(t, idsStarted) {
			t.Fatal("the proxy starts a packet IDS beside the offload")
		}
	}

	c.setSpec(t, rawConfig(`{"ids":{"enabled":true,`+offload+`}}`))
	eventually(t, afterASync, "the proxy is ready with the IDS on", c.ready)
	eventually(t, soon, "the proxy starts the IDS it was asked for", func() string {
		if !c.proxyLogged(t, idsStarted) {
			return "the log has no start of the IDS"
		}
		return ""
	})
}

// A hostPath for post_tls offload reaches the proxy, and the config is checked
// without it. A refusal is then no verdict, which Required holds, and a
// volume that takes a name of the operator's is not applied.
func TestProxyHostPathVolumeForPostTLSOffload(t *testing.T) {
	c := newCluster(t)
	volume := corev1.Volume{Name: hostPathVolume, VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{
		Path: runSynapse, Type: ptrTo(corev1.HostPathDirectoryOrCreate),
	}}}
	mount := corev1.VolumeMount{Name: hostPathVolume, MountPath: runSynapse}
	c.startCheckedProxy(t, func(s *synapsev1alpha1.SynapseProxySpec) {
		s.ConfigCheck = &synapsev1alpha1.ConfigCheckSpec{Policy: synapsev1alpha1.ConfigCheckRequired}
		s.Volumes = []corev1.Volume{volume}
		s.VolumeMounts = []corev1.VolumeMount{mount}
		rawConfig(`{"ids":{` + offload + `}}`)(s)
	})
	eventually(t, afterASync, "the proxy becomes ready", c.ready)

	c.checkUserVolume(t, c.deployment(t).Spec.Template.Spec, volume, mount)
	// It is the node's directory, not one of the pod's own.
	nodeShell(t, "echo from-the-node > "+runSynapse+"/e2e-marker")
	c.proxyReads(t, runSynapse+"/e2e-marker", "from-the-node")

	job := c.passedCheckJob(t)
	pod := c.checkPod(t, job.Name)
	for _, v := range pod.Spec.Volumes {
		if v.HostPath != nil || v.Name == hostPathVolume {
			t.Errorf("the check pod has the volume %s of the host", v.Name)
		}
	}

	d := c.deployment(t)
	secret, image, pods := configSecret(d), d.Spec.Template.Spec.Containers[0].Image, c.pods(t)

	// The refusal may be for want of the volume, so it is no verdict.
	c.setSpec(t, rawConfig(`{"ids":{"enforce_block":"maybe",`+offload+`}}`))
	var cond *metav1.Condition
	eventually(t, afterASync, "the refused config is held as one that could not be checked", func() string {
		var reason string
		reason, cond = c.hasCondition(conditionConfigValid, metav1.ConditionUnknown, reasonCheckNotRun)
		return reason
	})
	for _, want := range []string{"cannot mirror the volumes " + hostPathVolume, "enforce_block"} {
		if !strings.Contains(cond.Message, want) {
			t.Errorf("the held config says %q, want it to say %q", cond.Message, want)
		}
	}
	if reason, _ := c.hasCondition(conditionReady, metav1.ConditionFalse, reasonCheckNotRun); reason != "" {
		t.Errorf("a held proxy: %s", reason)
	}
	c.stayFor(t, 20*time.Second, secret, pods, image)

	// With a config that would pass, so that only the volume is at fault.
	c.setSpec(t, func(s *synapsev1alpha1.SynapseProxySpec) {
		rawConfig(`{"ids":{` + offload + `}}`)(s)
		logLevel("debug")(s)
		s.Volumes = append(s.Volumes, corev1.Volume{Name: "data", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}})
		s.VolumeMounts = append(s.VolumeMounts, corev1.VolumeMount{Name: "data", MountPath: "/srv/e2e"})
	})
	eventually(t, soon, "the reserved volume name is reported", func() string {
		var reason string
		reason, cond = c.hasCondition(conditionConfigValid, metav1.ConditionFalse, reasonInvalidVolumes)
		return reason
	})
	if !strings.Contains(cond.Message, `"data"`) {
		t.Errorf("the refusal says %q, want it to name the volume data", cond.Message)
	}
	c.stayFor(t, 20*time.Second, secret, pods, image)
}

// A ConfigMap volume reaches the proxy, and the check pod read-only, so the
// check's verdict stands: a passing config is applied and a refused one is
// refused.
func TestProxyConfigMapVolumeIsMirroredIntoTheCheck(t *testing.T) {
	c := newCluster(t)
	c.startCheckedProxy(t, logLevel("info"))
	c.create(t, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: proxyNamespace, Name: "e2e-lists"},
		Data:       map[string]string{"list.txt": "from-the-configmap"},
	})
	eventually(t, afterASync, "the proxy becomes ready", c.ready)
	before := c.pods(t)

	volume := corev1.Volume{Name: configMapVolume, VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
		LocalObjectReference: corev1.LocalObjectReference{Name: "e2e-lists"},
		// What the API server would set, so the volume compares equal.
		DefaultMode: ptrTo(int32(0o644)),
	}}}
	// Writable as the user wrote it: the check's copy must not be.
	mount := corev1.VolumeMount{Name: configMapVolume, MountPath: configMapMounted}
	c.setSpec(t, func(s *synapsev1alpha1.SynapseProxySpec) {
		s.Volumes = []corev1.Volume{volume}
		s.VolumeMounts = []corev1.VolumeMount{mount}
	})
	eventually(t, afterASync, "the pods roll to the volume", func() string { return c.replaced(before) })

	c.checkUserVolume(t, c.deployment(t).Spec.Template.Spec, volume, mount)
	c.proxyReads(t, configMapMounted+"/list.txt", "from-the-configmap")

	job := c.passedCheckJob(t)
	pod := c.checkPod(t, job.Name)
	readOnly := mount
	readOnly.ReadOnly = true
	c.checkUserVolume(t, pod.Spec, volume, readOnly)
	// The proxy reads its files as root, so the check of them does, without
	// capabilities.
	if psc := pod.Spec.SecurityContext; psc == nil || psc.RunAsUser == nil || *psc.RunAsUser != 0 {
		t.Errorf("the check of a proxy with volumes runs as %+v, want uid 0", psc)
	}
	if sc := pod.Spec.Containers[0].SecurityContext; sc == nil || sc.Capabilities == nil ||
		!slices.Equal(sc.Capabilities.Drop, []corev1.Capability{"ALL"}) || len(sc.Capabilities.Add) != 0 {
		t.Errorf("the check's security context is %+v, want drop ALL and nothing added", sc)
	}

	// The check has every volume, so its refusal is a verdict.
	d := c.deployment(t)
	secret, image, pods := configSecret(d), d.Spec.Template.Spec.Containers[0].Image, c.pods(t)
	c.setSpec(t, refused)
	eventually(t, afterASync, "the refusal is reported", func() string {
		reason, _ := c.hasCondition(conditionConfigValid, metav1.ConditionFalse, reasonCheckFailed)
		return reason
	})
	c.stayFor(t, 20*time.Second, secret, pods, image)
}

// checkUserVolume fails the test unless the pod has the volume as written and
// its first container mounts it as given.
func (c *cluster) checkUserVolume(t *testing.T, pod corev1.PodSpec, volume corev1.Volume, mount corev1.VolumeMount) {
	t.Helper()
	i := slices.IndexFunc(pod.Volumes, func(v corev1.Volume) bool { return v.Name == volume.Name })
	if i < 0 || !reflect.DeepEqual(pod.Volumes[i], volume) {
		t.Fatalf("the pod's volumes are %+v, want %+v among them", pod.Volumes, volume)
	}
	if !slices.ContainsFunc(pod.Containers[0].VolumeMounts, func(m corev1.VolumeMount) bool { return reflect.DeepEqual(m, mount) }) {
		t.Fatalf("the container's mounts are %+v, want %+v among them", pod.Containers[0].VolumeMounts, mount)
	}
}

// proxyReads fails the test unless the running proxy sees want in the file.
// The Synapse image has no program to read it with, so the node reads it
// through the container's root.
func (c *cluster) proxyReads(t *testing.T, file, want string) {
	t.Helper()
	pods := c.pods(t)
	if len(pods) != 1 {
		t.Fatalf("the proxy has %d pods, want 1", len(pods))
	}
	got := nodeShell(t, fmt.Sprintf(`id=$(crictl ps -q --name '^synapse$' --label io.kubernetes.pod.uid=%s) &&
pid=$(crictl inspect --output go-template --template '{{.info.pid}}' "$id") &&
cat "/proc/$pid/root%s"`, pods[0], file))
	if got != want {
		t.Errorf("the proxy reads %q from %s, want %q", got, file, want)
	}
}

// passedCheckJob is the check Job of the verdict the status holds, which has
// to be Passed.
func (c *cluster) passedCheckJob(t *testing.T) batchv1.Job {
	t.Helper()
	cs := c.proxy(t).Status.ConfigCheck
	if cs == nil || cs.Result != synapsev1alpha1.ConfigCheckPassed {
		t.Fatalf("status.configCheck is %+v, want Passed", cs)
	}
	for _, j := range c.checkJobsNow(t) {
		if j.Annotations["synapse.gen0sec.com/check-key"] == cs.Hash {
			return j
		}
	}
	t.Fatalf("no check Job has the key %s", cs.Hash)
	return batchv1.Job{}
}

// replaced reports "" when the proxy is ready and none of the old pods is left.
func (c *cluster) replaced(old []types.UID) string {
	if reason := c.ready(); reason != "" {
		return reason
	}
	now, err := c.listPods(true)
	if err != nil {
		return err.Error()
	}
	for _, uid := range now {
		if slices.Contains(old, uid) {
			return "a pod from before has not stopped yet"
		}
	}
	return ""
}
