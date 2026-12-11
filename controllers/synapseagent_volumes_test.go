package controllers

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kptr "k8s.io/utils/ptr"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

func emptyDirVolume(name string) corev1.Volume {
	return corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}
}

func rulesConfigMapVolume(name string) corev1.Volume {
	return corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{
		ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "my-rules"}},
	}}
}

func withVolumes(vols []corev1.Volume, mounts []corev1.VolumeMount) func(*synapsev1alpha1.SynapseAgentSpec) {
	return func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.Volumes = vols
		s.VolumeMounts = mounts
	}
}

func TestAgentDaemonSet_UserVolumesAppendedInOrder(t *testing.T) {
	plain := buildAgentDaemonSet(nodeAgent(), "h")
	a := nodeAgent(withVolumes(
		[]corev1.Volume{emptyDirVolume("zeta"), rulesConfigMapVolume("alpha")},
		[]corev1.VolumeMount{
			{Name: "zeta", MountPath: "/mnt/zeta"},
			{Name: "alpha", MountPath: "/etc/synapse/rules", ReadOnly: true},
		}))
	ds := buildAgentDaemonSet(a, "h")

	vols, base := agentPodSpec(ds).Volumes, agentPodSpec(plain).Volumes
	if len(vols) != len(base)+2 {
		t.Fatalf("%d volumes, want %d", len(vols), len(base)+2)
	}
	for i := range base {
		if vols[i].Name != base[i].Name {
			t.Errorf("operator volume %d = %q, want %q", i, vols[i].Name, base[i].Name)
		}
	}
	if vols[len(base)].Name != "zeta" || vols[len(base)+1].Name != "alpha" {
		t.Errorf("user volumes out of spec order: %v", vols[len(base):])
	}

	mounts, baseMounts := agentContainer(t, ds).VolumeMounts, agentContainer(t, plain).VolumeMounts
	if len(mounts) != len(baseMounts)+2 {
		t.Fatalf("%d mounts, want %d", len(mounts), len(baseMounts)+2)
	}
	for i := range baseMounts {
		if mounts[i].Name != baseMounts[i].Name || mounts[i].MountPath != baseMounts[i].MountPath {
			t.Errorf("operator mount %d = %+v, want %+v", i, mounts[i], baseMounts[i])
		}
	}
	if m := mounts[len(baseMounts)+1]; m.Name != "alpha" || m.MountPath != "/etc/synapse/rules" || !m.ReadOnly {
		t.Errorf("last mount = %+v", m)
	}
}

func TestValidateAgentVolumes(t *testing.T) {
	vol := func(name string) corev1.Volume { return emptyDirVolume(name) }
	mount := func(name, p string) corev1.VolumeMount { return corev1.VolumeMount{Name: name, MountPath: p} }

	cases := []struct {
		name   string
		vols   []corev1.Volume
		mounts []corev1.VolumeMount
		want   string // "" means valid; else a substring of the message
	}{
		{name: "none"},
		{name: "valid", vols: []corev1.Volume{vol("rules")}, mounts: []corev1.VolumeMount{mount("rules", "/etc/synapse/rules")}},
		{name: "volume without a mount", vols: []corev1.Volume{vol("rules")}},
		{name: "sibling of an operator path", vols: []corev1.Volume{vol("x")}, mounts: []corev1.VolumeMount{mount("x", "/var/lib/synapse-extra")}},
		{name: "reserved config", vols: []corev1.Volume{vol("config")}, want: `"config"`},
		{name: "reserved data", vols: []corev1.Volume{vol("data")}, want: `"data"`},
		{name: "reserved bpffs", vols: []corev1.Volume{vol("bpffs")}, want: `"bpffs"`},
		{name: "reserved debugfs", vols: []corev1.Volume{vol("debugfs")}, want: `"debugfs"`},
		{name: "reserved modules", vols: []corev1.Volume{vol("modules")}, want: `"modules"`},
		{name: "reserved eve-log", vols: []corev1.Volume{vol("eve-log")}, want: `"eve-log"`},
		{name: "mount names no volume", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("b", "/mnt/b")}, want: `"b"`},
		{name: "relative path", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "mnt/a")}, want: "absolute"},
		{name: "empty path", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "")}, want: "absolute"},
		{name: "equals config dir", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "/etc/synapse/config")}, want: "/etc/synapse/config"},
		{name: "equals data dir", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "/var/lib/synapse")}, want: "/var/lib/synapse"},
		{name: "equals bpffs", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "/sys/fs/bpf")}, want: "/sys/fs/bpf"},
		{name: "equals debugfs", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "/sys/kernel/debug")}, want: "/sys/kernel/debug"},
		{name: "equals modules", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "/lib/modules")}, want: "/lib/modules"},
		{name: "equals eve dir", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "/var/log/synapse-eve")}, want: "/var/log/synapse-eve"},
		{name: "equals, trailing slash", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "/var/lib/synapse/")}, want: "/var/lib/synapse"},
		{name: "equals, dot dot", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "/tmp/../var/lib/synapse")}, want: "/var/lib/synapse"},
		{name: "parent of config dir", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "/etc/synapse")}, want: "/etc/synapse/config"},
		{name: "parent of bpffs", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "/sys")}, want: "/sys/fs/bpf"},
		{name: "root", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "/")}, want: "/etc/synapse/config"},
		{name: "child of data dir", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "/var/lib/synapse/rules")}, want: "/var/lib/synapse"},
		{name: "child of config dir", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "/etc/synapse/config/extra")}, want: "/etc/synapse/config"},
		{name: "child of eve dir", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "/var/log/synapse-eve/x")}, want: "/var/log/synapse-eve"},
		{name: "sibling of bpffs", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "/sys/fs/bpfx")}},
		{name: "child of bpffs", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "/sys/fs/bpf/x")}, want: "/sys/fs/bpf"},
		{name: "child of debugfs", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "/sys/kernel/debug/x")}, want: "/sys/kernel/debug"},
		{name: "child of modules", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "/lib/modules/x")}, want: "/lib/modules"},
		{name: "parent of data dir", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "/var/lib")}, want: "/var/lib/synapse"},
		{name: "parent of debugfs", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "/sys/kernel")}, want: "/sys/kernel/debug"},
		{name: "parent of modules", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "/lib")}, want: "/lib/modules"},
		{name: "parent of eve dir", vols: []corev1.Volume{vol("a")}, mounts: []corev1.VolumeMount{mount("a", "/var/log")}, want: "/var/log/synapse-eve"},
		{name: "name not a DNS label", vols: []corev1.Volume{vol("Bad_Name")}, want: `"Bad_Name"`},
		{name: "no source", vols: []corev1.Volume{{Name: "a"}}, want: `"a"`},
		{name: "two sources", vols: []corev1.Volume{{Name: "a", VolumeSource: corev1.VolumeSource{
			EmptyDir:  &corev1.EmptyDirVolumeSource{},
			ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "c"}},
		}}}, want: `"a"`},
		{name: "one volume at two paths", vols: []corev1.Volume{vol("a")},
			mounts: []corev1.VolumeMount{mount("a", "/mnt/one"), mount("a", "/mnt/two")}},
		{name: "subPath", vols: []corev1.Volume{vol("a")},
			mounts: []corev1.VolumeMount{{Name: "a", MountPath: "/mnt/a", SubPath: "f"}}, want: "subPath"},
		{name: "subPathExpr", vols: []corev1.Volume{vol("a")},
			mounts: []corev1.VolumeMount{{Name: "a", MountPath: "/mnt/a", SubPathExpr: "$(POD_NAME)"}}, want: "subPathExpr"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := validateAgentVolumes(&synapsev1alpha1.SynapseAgentSpec{Volumes: c.vols, VolumeMounts: c.mounts})
			if c.want == "" {
				if got != "" {
					t.Fatalf("refused a valid spec: %s", got)
				}
				return
			}
			if got == "" {
				t.Fatalf("accepted; want a message containing %q", c.want)
			}
			if !strings.Contains(got, c.want) {
				t.Errorf("message %q does not contain %q", got, c.want)
			}
		})
	}
}

func TestValidateAgentVolumes_EdgeBaselineIsReservedOnlyWhileOn(t *testing.T) {
	user := func(b *synapsev1alpha1.EdgeBaselineSpec) *synapsev1alpha1.SynapseAgentSpec {
		s := &synapsev1alpha1.SynapseAgentSpec{
			Volumes:      []corev1.Volume{emptyDirVolume("edge-baseline"), emptyDirVolume("other")},
			VolumeMounts: []corev1.VolumeMount{{Name: "other", MountPath: "/var/lib/synapse-baseline/x"}},
		}
		if b != nil {
			s.EastWest = &synapsev1alpha1.AgentEastWestSpec{Baseline: b}
		}
		return s
	}
	for name, b := range map[string]*synapsev1alpha1.EdgeBaselineSpec{
		"unset": nil, "empty east-west": {}, "off": {Enabled: false},
	} {
		if name == "empty east-west" {
			s := user(nil)
			s.EastWest = &synapsev1alpha1.AgentEastWestSpec{}
			if got := validateAgentVolumes(s); got != "" {
				t.Errorf("%s: refused: %s", name, got)
			}
			continue
		}
		if got := validateAgentVolumes(user(b)); got != "" {
			t.Errorf("%s: refused: %s", name, got)
		}
	}

	on := &synapsev1alpha1.EdgeBaselineSpec{Enabled: true}
	if got := validateAgentVolumes(user(on)); !strings.Contains(got, `"edge-baseline"`) {
		t.Errorf("volume name with the baseline on: %q, want it to name edge-baseline", got)
	}
	s := user(on)
	s.Volumes = s.Volumes[1:]
	if got := validateAgentVolumes(s); !strings.Contains(got, "/var/lib/synapse-baseline") {
		t.Errorf("mount path with the baseline on: %q, want it to name /var/lib/synapse-baseline", got)
	}
}

func TestAgent_VolumesRoundTrip(t *testing.T) {
	e := newAgentEnv(t)
	a := e.running(withVolumes(
		[]corev1.Volume{rulesConfigMapVolume("rules")},
		[]corev1.VolumeMount{{Name: "rules", MountPath: "/etc/synapse/rules", ReadOnly: true}}))

	wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
	ds := e.daemonSet()
	cm := agentVolume(t, ds, "rules").ConfigMap
	if cm == nil || cm.Name != "my-rules" {
		t.Errorf("rules volume = %+v", cm)
	}
	if m := agentMountAt(t, agentContainer(t, ds), "/etc/synapse/rules"); m.Name != "rules" || !m.ReadOnly {
		t.Errorf("rules mount = %+v", m)
	}
}

func TestAgent_InvalidVolumes(t *testing.T) {
	e := newAgentEnv(t)
	a := e.agent(withVolumes([]corev1.Volume{emptyDirVolume("data")}, nil))
	e.reconcile(a)

	c := wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionFalse, ReasonInvalidVolumes)
	if !strings.Contains(c.Message, `"data"`) {
		t.Errorf("message does not name the volume: %s", c.Message)
	}
	wantAgentCondition(t, a, ConditionReady, metav1.ConditionFalse, ReasonConfigInvalid)
	e.wantNothingApplied()

	// Once running, an invalid edit leaves what runs alone.
	e = newAgentEnv(t)
	a = e.running()
	secret, ds := e.configSecret(), e.daemonSet()
	hash := a.Status.ConfigHash
	e.edit(a, withVolumes([]corev1.Volume{emptyDirVolume("x")},
		[]corev1.VolumeMount{{Name: "x", MountPath: "/var/lib/synapse/x"}}))
	e.reconcile(a)
	c = wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionFalse, ReasonInvalidVolumes)
	if !strings.Contains(c.Message, "/var/lib/synapse/x") {
		t.Errorf("message does not name the path: %s", c.Message)
	}
	if e.configSecret().ResourceVersion != secret.ResourceVersion || e.daemonSet().ResourceVersion != ds.ResourceVersion {
		t.Error("the running objects were touched")
	}
	if a.Status.ConfigHash != hash {
		t.Errorf("configHash = %q, want the running config's %q", a.Status.ConfigHash, hash)
	}
	if !strings.Contains(e.events(), ReasonConfigInvalid) {
		t.Error("no event")
	}
}

func TestAgent_AddingAVolumeRollsTheTemplate(t *testing.T) {
	e := newAgentEnv(t)
	a := e.running()
	before := e.daemonSet()

	e.edit(a, withVolumes([]corev1.Volume{emptyDirVolume("scratch")},
		[]corev1.VolumeMount{{Name: "scratch", MountPath: "/mnt/scratch"}}))
	e.reconcile(a)

	after := e.daemonSet()
	if after.Generation == before.Generation {
		t.Error("the DaemonSet generation did not change: the pods will not roll")
	}
	agentVolume(t, after, "scratch")
}

func TestAgentDaemonSet_ReservedListsCoverTheBuilder(t *testing.T) {
	agent := nodeAgent(func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.HostNetwork = kptr.To(true)
		s.Logging = &synapsev1alpha1.AgentLoggingSpec{Eve: &synapsev1alpha1.EveLogSpec{Enabled: true, Output: "file"}}
		s.EastWest = &synapsev1alpha1.AgentEastWestSpec{Baseline: &synapsev1alpha1.EdgeBaselineSpec{Enabled: true}}
	})
	ds := buildAgentDaemonSet(agent, "h")
	spec := &agent.Spec
	names := map[string]bool{}
	for _, n := range agentReservedVolumeNames(spec) {
		names[n] = true
	}
	paths := map[string]bool{}
	for _, p := range agentReservedMountPaths(spec) {
		paths[p] = true
	}
	built := map[string]bool{}
	for _, v := range agentPodSpec(ds).Volumes {
		built[v.Name] = true
		if !names[v.Name] {
			t.Errorf("operator volume %q is not reserved", v.Name)
		}
	}
	mounted := map[string]bool{}
	for _, m := range agentContainer(t, ds).VolumeMounts {
		mounted[m.MountPath] = true
		if !paths[m.MountPath] {
			t.Errorf("operator mount path %q is not reserved", m.MountPath)
		}
	}
	for n := range names {
		if !built[n] {
			t.Errorf("reserved volume %q is not built here, so the test does not cover it", n)
		}
	}
	for p := range paths {
		if !mounted[p] {
			t.Errorf("reserved path %q is not mounted here, so the test does not cover it", p)
		}
	}
}

func TestAgent_DuplicateMountPathRefusedAtAdmission(t *testing.T) {
	e := newAgentEnv(t)
	a := &synapsev1alpha1.SynapseAgent{
		ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: e.name},
		Spec:       synapsev1alpha1.SynapseAgentSpec{Image: "example.test/synapse:1.0.0"},
	}
	withVolumes([]corev1.Volume{emptyDirVolume("a"), emptyDirVolume("b")},
		[]corev1.VolumeMount{{Name: "a", MountPath: "/mnt/x"}, {Name: "b", MountPath: "/mnt/x"}})(&a.Spec)
	if err := e.k8s.Create(e.ctx, a); err == nil {
		t.Fatal("two mounts on one mountPath were admitted")
	}
}

func TestAgent_OneVolumeAtTwoPaths(t *testing.T) {
	e := newAgentEnv(t)
	a := e.running(withVolumes([]corev1.Volume{emptyDirVolume("a")},
		[]corev1.VolumeMount{{Name: "a", MountPath: "/mnt/one"}, {Name: "a", MountPath: "/mnt/two", ReadOnly: true}}))
	wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionTrue, ReasonRendered)
	c := agentContainer(t, e.daemonSet())
	agentMountAt(t, c, "/mnt/one")
	if m := agentMountAt(t, c, "/mnt/two"); m.Name != "a" || !m.ReadOnly {
		t.Errorf("second mount = %+v", m)
	}
}

func TestAgent_InvalidVolumeKeepsTheSecretWithAHomeNetChange(t *testing.T) {
	e := newAgentEnv(t)
	a := e.running()
	secret := e.configSecret()
	e.edit(a, func(s *synapsev1alpha1.SynapseAgentSpec) {
		s.IDS = &synapsev1alpha1.AgentIDSSpec{HomeNet: []string{"203.0.113.0/24"}}
		s.Volumes = []corev1.Volume{emptyDirVolume("Bad_Name")}
	})
	e.reconcile(a)

	c := wantAgentCondition(t, a, ConditionConfigValid, metav1.ConditionFalse, ReasonInvalidVolumes)
	if !strings.Contains(c.Message, `"Bad_Name"`) {
		t.Errorf("message: %s", c.Message)
	}
	if c.ObservedGeneration != a.Generation {
		t.Errorf("observedGeneration = %d, want %d", c.ObservedGeneration, a.Generation)
	}
	if e.configSecret().ResourceVersion != secret.ResourceVersion {
		t.Error("the config Secret was written")
	}
}
