package controllers

import (
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

func hostPathVolume(name string) corev1.Volume {
	return corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{
		HostPath: &corev1.HostPathVolumeSource{Path: "/run/synapse"},
	}}
}

func proxyVolumes(vols []corev1.Volume, mounts []corev1.VolumeMount) func(*synapsev1alpha1.SynapseProxySpec) {
	return func(s *synapsev1alpha1.SynapseProxySpec) {
		s.Volumes = vols
		s.VolumeMounts = mounts
	}
}

func rulesMounted() func(*synapsev1alpha1.SynapseProxySpec) {
	return proxyVolumes(
		[]corev1.Volume{rulesConfigMapVolume("rules")},
		[]corev1.VolumeMount{{Name: "rules", MountPath: "/etc/synapse/rules"}})
}

func hostMounted() func(*synapsev1alpha1.SynapseProxySpec) {
	return proxyVolumes(
		[]corev1.Volume{hostPathVolume("host")},
		[]corev1.VolumeMount{{Name: "host", MountPath: "/run/synapse"}})
}

func TestValidateProxyVolumes(t *testing.T) {
	type tcase struct {
		name   string
		vols   []corev1.Volume
		mounts []corev1.VolumeMount
		want   string // "" means accepted
	}
	one := func(name, volume, at, want string) tcase {
		return tcase{name, []corev1.Volume{emptyDirVolume(volume)},
			[]corev1.VolumeMount{{Name: volume, MountPath: at}}, want}
	}
	cases := []tcase{
		{name: "nothing"},
		one("the host runtime directory", "x", "/run/synapse", ""),
		one("a rules directory", "x", "/etc/synapse/rules", ""),
		one("a relative path", "x", "mnt/x", "mnt/x"),
		{"an undeclared volume", nil, []corev1.VolumeMount{{Name: "ghost", MountPath: "/mnt/x"}}, "ghost"},
		{"a subPath", []corev1.Volume{emptyDirVolume("x")},
			[]corev1.VolumeMount{{Name: "x", MountPath: "/mnt/x", SubPath: "a"}}, "subPath"},
	}
	for _, n := range []string{"config", "upstreams", "certs", "sticky-key", "data", "cert-names"} {
		cases = append(cases, one("the name "+n, n, "/mnt/x", n))
	}
	for _, p := range []string{"/etc/synapse/config", "/etc/synapse/upstreams", "/etc/synapse/certs",
		"/etc/synapse/sticky", "/var/lib/synapse"} {
		cases = append(cases,
			one("equal to "+p, "x", p, p),
			one("inside "+p, "x", p+"/sub", p+"/sub"),
			one("containing "+p, "x", path.Dir(p), path.Dir(p)))
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := validateProxyVolumes(&synapsev1alpha1.SynapseProxySpec{Volumes: tc.vols, VolumeMounts: tc.mounts})
			switch {
			case tc.want == "" && got != "":
				t.Errorf("rejected: %s", got)
			case tc.want != "" && !strings.Contains(got, tc.want):
				t.Errorf("message %q does not mention %q", got, tc.want)
			}
		})
	}
}

func TestProxyDeployment_UserVolumesAppendedInOrder(t *testing.T) {
	base := buildProxyDeployment(edgeProxy(), "s").Spec.Template.Spec
	got := buildProxyDeployment(edgeProxy(proxyVolumes(
		[]corev1.Volume{emptyDirVolume("zeta"), rulesConfigMapVolume("alpha")},
		[]corev1.VolumeMount{
			{Name: "zeta", MountPath: "/mnt/zeta"},
			{Name: "alpha", MountPath: "/etc/synapse/rules", ReadOnly: true},
		})), "s").Spec.Template.Spec

	want := append(volumeNames(base.Volumes), "zeta", "alpha")
	if names := volumeNames(got.Volumes); !slices.Equal(names, want) {
		t.Errorf("volumes = %v, want %v", names, want)
	}
	mounts, baseMounts := got.Containers[0].VolumeMounts, base.Containers[0].VolumeMounts
	wantPaths := append(mountPaths(baseMounts), "/mnt/zeta", "/etc/synapse/rules")
	if paths := mountPaths(mounts); !slices.Equal(paths, wantPaths) {
		t.Fatalf("mount paths = %v, want %v", paths, wantPaths)
	}
	if m := mounts[len(mounts)-1]; m.Name != "alpha" || !m.ReadOnly || mounts[len(mounts)-2].ReadOnly {
		t.Errorf("user mounts were changed: %+v", mounts[len(baseMounts):])
	}
}

func volumeNames(volumes []corev1.Volume) []string {
	names := make([]string, len(volumes))
	for i, v := range volumes {
		names[i] = v.Name
	}
	return names
}

func mountPaths(mounts []corev1.VolumeMount) []string {
	paths := make([]string, len(mounts))
	for i, m := range mounts {
		paths[i] = m.MountPath
	}
	return paths
}

func tenantCheckInput(p *synapsev1alpha1.SynapseProxy) checkInput {
	return (&tenantStep{proxy: p}).checkInput(
		&tenantSet{ID: "id", Hash: "hash", Set: &responsePageSet{}},
		&tenantInputs{secretName: "edge-config"})
}

func stickyRoutesCheckInput(p *synapsev1alpha1.SynapseProxy) checkInput {
	return routesCheckInput(p, "edge-config", "", synapsev1alpha1.ConfigCheckIfPossible,
		routesCandidate{Upstreams: "upstreams: {}\n", Sticky: true, CertNames: []string{"a.crt"}})
}

func TestProxyDeployment_ReservedListsCoverTheBuilder(t *testing.T) {
	p := edgeProxy()
	specs := []corev1.PodSpec{buildProxyDeployment(p, "s").Spec.Template.Spec}
	for _, in := range []checkInput{
		proxyCheckInput(p, "edge-config", "h", "", synapsev1alpha1.ConfigCheckIfPossible, nil),
		stickyRoutesCheckInput(p),
		tenantCheckInput(p),
	} {
		job, _ := buildCheckJob(in)
		specs = append(specs, job.Spec.Template.Spec)
	}

	built, mounted := map[string]bool{}, map[string]bool{}
	for _, spec := range specs {
		for _, v := range spec.Volumes {
			built[v.Name] = true
			if !slices.Contains(proxyReservedVolumes, v.Name) {
				t.Errorf("operator volume %q is not reserved", v.Name)
			}
		}
		for _, c := range spec.Containers {
			for _, m := range c.VolumeMounts {
				mounted[m.MountPath] = true
				if !slices.Contains(proxyReservedPaths, m.MountPath) {
					t.Errorf("operator mount path %q is not reserved", m.MountPath)
				}
			}
		}
	}
	for _, n := range proxyReservedVolumes {
		if !built[n] {
			t.Errorf("reserved volume %q is not built here, so the test does not cover it", n)
		}
	}
	for _, p := range proxyReservedPaths {
		if !mounted[p] {
			t.Errorf("reserved path %q is not mounted here, so the test does not cover it", p)
		}
	}
}

func TestProxy_InvalidVolumes(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running(proxyVolumes(
		[]corev1.Volume{emptyDirVolume("x")},
		[]corev1.VolumeMount{{Name: "x", MountPath: "/var/lib/synapse/x"}}))

	c := wantCondition(t, p, ConditionConfigValid, metav1.ConditionFalse, ReasonInvalidVolumes)
	if !strings.Contains(c.Message, "/var/lib/synapse/x") {
		t.Errorf("message %q does not name the mount", c.Message)
	}
	if got := e.configSecrets(); len(got) != 0 {
		t.Errorf("config Secrets were created: %v", got)
	}
	if e.get("edge", &appsv1.Deployment{}) {
		t.Error("a Deployment was created")
	}
}

func TestProxy_AddingAVolumeRollsTheTemplateButKeepsTheConfig(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running()
	secret, hash := e.configSecretName(), p.Status.ConfigHash

	e.edit(p, rulesMounted())
	e.reconcile(p)

	volumeNamed(t, e.deployment(), "rules")
	if e.configSecretName() != secret || p.Status.ConfigHash != hash {
		t.Errorf("the config changed: %s/%s, was %s/%s", e.configSecretName(), p.Status.ConfigHash, secret, hash)
	}
}

func TestProxy_RemovedVolumeIsRemoved(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running(rulesMounted())
	volumeNamed(t, e.deployment(), "rules")

	e.edit(p, proxyVolumes(nil, nil))
	e.reconcile(p)

	spec := e.deployment().Spec.Template.Spec
	if slices.Contains(volumeNames(spec.Volumes), "rules") {
		t.Errorf("the volume is still there: %v", volumeNames(spec.Volumes))
	}
	if slices.Contains(mountPaths(spec.Containers[0].VolumeMounts), "/etc/synapse/rules") {
		t.Error("the mount is still there")
	}
}

func TestProxyCheckInput_MirrorsUserVolumes(t *testing.T) {
	check := func(p *synapsev1alpha1.SynapseProxy) checkInput {
		return proxyCheckInput(p, "edge-config", "h", "", synapsev1alpha1.ConfigCheckIfPossible, nil)
	}
	plain := check(edgeProxy())
	in := check(edgeProxy(proxyVolumes(
		[]corev1.Volume{rulesConfigMapVolume("rules"), hostPathVolume("host")},
		[]corev1.VolumeMount{
			{Name: "rules", MountPath: "/etc/synapse/rules"},
			{Name: "host", MountPath: "/run/synapse"},
		})))

	if want := append(volumeNames(plain.Volumes), "rules"); !slices.Equal(volumeNames(in.Volumes), want) {
		t.Errorf("check volumes = %v, want %v", volumeNames(in.Volumes), want)
	}
	if want := append(mountPaths(plain.Mounts), "/etc/synapse/rules"); !slices.Equal(mountPaths(in.Mounts), want) {
		t.Fatalf("check mounts = %v, want %v", mountPaths(in.Mounts), want)
	}
	if !in.Mounts[len(in.Mounts)-1].ReadOnly {
		t.Error("the mirrored mount is writable")
	}
	if !slices.Equal(in.Unmirrored, []string{"host"}) {
		t.Errorf("unmirrored = %v, want [host]", in.Unmirrored)
	}
	if !in.RunAsRoot {
		t.Error("the check pod cannot read what the proxy reads as root")
	}
	if in.Key() == plain.Key() {
		t.Error("the key does not follow the user volumes")
	}
}

func TestProxyCheckInput_NoUserVolumesChangesNothing(t *testing.T) {
	in := proxyCheckInput(edgeProxy(), "edge-config", "h", "", synapsev1alpha1.ConfigCheckIfPossible, nil)
	if in.RunAsRoot || len(in.Unmirrored) != 0 || in.ConfigHash != "h" {
		t.Errorf("RunAsRoot %v, Unmirrored %v, ConfigHash %q", in.RunAsRoot, in.Unmirrored, in.ConfigHash)
	}

	e := newProxyEnv(t)
	p := e.running()
	e.withChecker(real)
	e.debug(p, "debug")
	e.reconcile(p)
	if got, ok := e.onlyCheckJob().Annotations[checkGenAnnotation]; ok {
		t.Errorf("the check Job of a proxy without volumes carries generation %s", got)
	}
}

// refused takes a running proxy to the reconcile that reads a refusal.
func (e *proxyEnv) refused(p *synapsev1alpha1.SynapseProxy) {
	e.t.Helper()
	e.debug(p, "debug")
	e.reconcile(p)
	job := e.onlyCheckJob()
	e.reconcile(p) // the candidate, which the pod needs
	e.ran(job, 1, "error: rules: no such file\n")
	e.reconcile(p)
}

func TestProxy_RefusalWithAnUnmirroredVolumeIsNoVerdict(t *testing.T) {
	for _, policy := range []synapsev1alpha1.ConfigCheckPolicy{synapsev1alpha1.ConfigCheckIfPossible, synapsev1alpha1.ConfigCheckRequired} {
		t.Run(string(policy), func(t *testing.T) {
			e := newProxyEnv(t)
			p := e.running(e.policy(policy), hostMounted())
			first := e.configSecretName()
			events := e.withChecker(real)

			e.refused(p)

			if policy == synapsev1alpha1.ConfigCheckIfPossible {
				if e.configSecretName() == first {
					t.Error("the config was held although the check had no verdict")
				}
				if st := p.Status.ConfigCheck; st == nil || st.Result != synapsev1alpha1.ConfigCheckNotRun {
					t.Errorf("status.configCheck is %+v", st)
				}
				if got := drain(events); !hasEvent(got, "cannot mirror the volumes host") {
					t.Errorf("no event naming the volume: %v", got)
				}
				return
			}
			if e.configSecretName() != first {
				t.Error("a refused config was applied under policy Required")
			}
			c := wantCondition(t, p, ConditionConfigValid, metav1.ConditionUnknown, ReasonCheckConfigNotRun)
			if !strings.Contains(c.Message, "cannot mirror the volumes host") {
				t.Errorf("message is %q", c.Message)
			}
		})
	}
}

func TestProxy_RefusalIsRecheckedOnANewGeneration(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running(rulesMounted())
	e.withChecker(real)
	e.refused(p)
	wantCondition(t, p, ConditionConfigValid, metav1.ConditionFalse, ReasonCheckConfigFailed)
	if st := p.Status.ConfigCheck; st == nil || st.Generation != p.Generation {
		t.Fatalf("status.configCheck is %+v, generation %d", st, p.Generation)
	}

	// Neither the config nor the mounts change.
	replicas := int32(3)
	e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) { s.Replicas = &replicas })
	e.reconcile(p)

	want := strconv.FormatInt(p.Generation, 10)
	if !slices.ContainsFunc(e.checkJobs(), func(j batchv1.Job) bool { return j.Annotations[checkGenAnnotation] == want }) {
		t.Errorf("no check Job for generation %s: the refusal was not checked again", want)
	}
}

func TestRoutesCheckInput_KeyFollowsTheUserVolumes(t *testing.T) {
	plain, mounted := edgeProxy(), edgeProxy(rulesMounted())
	elsewhere := edgeProxy(rulesMounted())
	elsewhere.Spec.VolumeMounts[0].MountPath = "/etc/synapse/other"

	for name, check := range map[string]func(*synapsev1alpha1.SynapseProxy) checkInput{
		"routes": stickyRoutesCheckInput, "tenant": tenantCheckInput,
	} {
		t.Run(name, func(t *testing.T) {
			a, b, c := check(plain), check(mounted), check(elsewhere)
			if a.Key() == b.Key() || b.Key() == c.Key() {
				t.Error("the key does not follow the user volumes")
			}
			if !slices.Contains(mountPaths(b.Mounts), "/etc/synapse/rules") || !b.RunAsRoot {
				t.Errorf("the check does not see the volume: %v, root %v", mountPaths(b.Mounts), b.RunAsRoot)
			}
			// A generation would check a settled refusal for ever.
			if b.Generation != 0 {
				t.Errorf("generation = %d", b.Generation)
			}
		})
	}
}
