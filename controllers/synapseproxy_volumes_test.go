package controllers

import (
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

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

// refusedVolumes are specs the proxy refuses and no Pod could be made from.
func refusedVolumes() map[string]func(*synapsev1alpha1.SynapseProxySpec) {
	return map[string]func(*synapsev1alpha1.SynapseProxySpec){
		"reserved name": proxyVolumes(
			[]corev1.Volume{rulesConfigMapVolume("config")},
			[]corev1.VolumeMount{{Name: "config", MountPath: "/mnt/x"}}),
		"reserved mount path": proxyVolumes(
			[]corev1.Volume{rulesConfigMapVolume("rules")},
			[]corev1.VolumeMount{{Name: "rules", MountPath: proxyConfigDir}}),
	}
}

func TestProxyCheckInput_RefusedVolumesAreNotMirrored(t *testing.T) {
	plain := []checkInput{stickyRoutesCheckInput(edgeProxy()), tenantCheckInput(edgeProxy())}
	for name, mutate := range refusedVolumes() {
		t.Run(name, func(t *testing.T) {
			p := edgeProxy(mutate)
			for i, in := range []checkInput{stickyRoutesCheckInput(p), tenantCheckInput(p)} {
				if !slices.Equal(volumeNames(in.Volumes), volumeNames(plain[i].Volumes)) ||
					!slices.Equal(mountPaths(in.Mounts), mountPaths(plain[i].Mounts)) {
					t.Errorf("the check mounts refused volumes: %v at %v", volumeNames(in.Volumes), mountPaths(in.Mounts))
				}
				if want := []string{p.Spec.VolumeMounts[0].Name}; !slices.Equal(in.Unmirrored, want) {
					t.Errorf("unmirrored = %v, want %v", in.Unmirrored, want)
				}
				if in.Key() == plain[i].Key() {
					t.Error("the key does not follow the user volumes")
				}
			}
		})
	}
}

func TestRoutesCheck_RefusedVolumesGiveNoVerdict(t *testing.T) {
	for name, mutate := range refusedVolumes() {
		for _, policy := range []synapsev1alpha1.ConfigCheckPolicy{synapsev1alpha1.ConfigCheckIfPossible, synapsev1alpha1.ConfigCheckRequired} {
			t.Run(name+"/"+string(policy), func(t *testing.T) {
				e := newProxyEnv(t)
				p := e.running(routesOptIn(policy))
				events := e.withRoutesChecker(real)
				old := e.routesFile(p)
				e.edit(p, mutate)

				e.route(p, "shop.example.com", nil)
				e.renderRoutes(p)
				jobs := e.routesJobs()
				if len(jobs) != 1 {
					t.Fatalf("want one routes check Job, have %d; events %v", len(jobs), drain(events))
				}
				e.renderRoutes(p)
				e.ran(jobs[0], 1, "error: rules: no such file\n")
				e.renderRoutes(p)
				e.reloaded(p)

				mounted := p.Spec.VolumeMounts[0].Name
				if policy == synapsev1alpha1.ConfigCheckRequired {
					if e.routesFile(p) != old {
						t.Error("an unchecked routes file was applied under policy Required")
					}
				} else {
					if !strings.Contains(e.routesFile(p), "shop.example.com") {
						t.Error("the routes were held although the check had no verdict")
					}
					if rc := p.Status.RoutesCheck; rc == nil || rc.Result != synapsev1alpha1.ConfigCheckNotRun {
						t.Errorf("status.routesCheck is %+v", rc)
					}
				}
				got := drain(events)
				if !hasEvent(got, "cannot mirror the volumes "+mounted) || hasEvent(got, "Warning CheckConfigFailed") {
					t.Errorf("events = %v", got)
				}
				e.reconcile(p)
				wantCondition(t, p, ConditionConfigValid, metav1.ConditionFalse, ReasonInvalidVolumes)
			})
		}
	}
}

func TestTenantStep_ARefusalWithAnUnmirroredVolumeIsNoVerdict(t *testing.T) {
	for name, passedBefore := range map[string]bool{"never passed": false, "passed before": true} {
		t.Run(name, func(t *testing.T) {
			e := newProxyEnv(t)
			p, _ := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
			e.edit(p, hostMounted())
			e.tenantCM("tenant", page("<p>one</p>"))
			claims := []string{"a.example.com=tenant"}
			t0 := time.Now()
			off := time.Duration(0)
			now := func() time.Time { return t0.Add(off) }
			e.routes.Checker.(*jobChecker).Now = now
			ev := &objEvents{}
			want, wantInUse, wantEvent := "NotRun", 0, "could not be checked and are not used"
			if passedBefore {
				e.ran(e.tenantCheck(p, claims...), 0, "")
				e.tenantRun(p, claims...)
				e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) { s.Image = "example.test/synapse:2.0.0" })
				want, wantInUse, wantEvent = "Passed", 1, "the pages that passed before stay in use"
			}
			e.tenantRunWith(p, ev, now, claims...)
			job := e.onlyTenantJob()
			e.tenantRunWith(p, ev, now, claims...)
			e.ran(job, 1, "error: rules: no such file\n")
			ev.got = nil

			s, m := e.tenantRunWith(p, ev, now, claims...)
			if len(m.tenantPassed) != wantInUse {
				t.Errorf("sets in use = %v, want %d", passedNames(m), wantInUse)
			}
			if got := e.ledger(p)[e.ns+"/tenant"].Result; got != want {
				t.Errorf("the verdict is %q, want %s", got, want)
			}
			if s.Requeue != checkNotRunRetry {
				t.Errorf("requeue = %s, want %s", s.Requeue, checkNotRunRetry)
			}
			if got := ev.reason(ReasonCheckConfigFailed); len(got) != 0 {
				t.Errorf("the pages were blamed: %v", got)
			}
			got := ev.reason(ReasonCheckConfigNotRun)
			if !slices.ContainsFunc(got, func(line string) bool {
				return strings.HasPrefix(line, p.Namespace+"/"+p.Name+" ") &&
					strings.Contains(line, wantEvent) && strings.Contains(line, "cannot mirror the volumes host")
			}) {
				t.Errorf("events = %v", got)
			}

			// Stands in for the Job's TTL of 600 s. A retry before that, at
			// 300 s, reads the same refusal again.
			if err := e.k8s.Delete(e.ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
				t.Fatal(err)
			}
			off = checkNotRunRetry + time.Minute
			e.tenantRunWith(p, ev, now, claims...)
			if retry := e.onlyTenantJob(); retry.UID == job.UID {
				t.Error("the check was not tried again")
			}
		})
	}
}

// absItemVolume passes validateProxyVolumes, and the API server refuses any
// pod that has it.
func absItemVolume() corev1.Volume {
	v := rulesConfigMapVolume("rules")
	v.ConfigMap.Items = []corev1.KeyToPath{{Key: "a", Path: "/abs"}}
	return v
}

func absItemMounted() func(*synapsev1alpha1.SynapseProxySpec) {
	return proxyVolumes(
		[]corev1.Volume{absItemVolume()},
		[]corev1.VolumeMount{{Name: "rules", MountPath: "/etc/synapse/rules"}})
}

const refusedJobMessage = "the API server refused the check Job: "

func TestJobChecker_AJobTheAPIServerRefusesIsNoVerdict(t *testing.T) {
	mode := int32(0o1000)
	badMode := rulesConfigMapVolume("rules")
	badMode.ConfigMap.DefaultMode = &mode
	cases := []struct {
		name, want string
		volume     corev1.Volume
	}{
		{"absolute item path", "must be a relative path", absItemVolume()},
		{"defaultMode out of range", "between 0 and 0777", badMode},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newProxyEnv(t)
			p := e.running()
			proxyVolumes([]corev1.Volume{c.volume},
				[]corev1.VolumeMount{{Name: "rules", MountPath: "/etc/synapse/rules"}})(&p.Spec)
			if msg := validateProxyVolumes(&p.Spec); msg != "" {
				t.Fatalf("the operator refuses the volume itself: %s", msg)
			}
			checker := &jobChecker{Client: e.k8s, Reader: e.k8s, Now: real}

			res, err := checker.Check(e.ctx, proxyCheckInput(p, "edge-config", "h", "", synapsev1alpha1.ConfigCheckIfPossible, nil))
			if err != nil {
				t.Fatalf("the check failed: %v", err)
			}
			if res.State != checkNotRun || !strings.HasPrefix(res.Message, refusedJobMessage) || !strings.Contains(res.Message, c.want) {
				t.Errorf("result = %+v", res)
			}
			if len(res.Message) > checkMessageMax {
				t.Errorf("the message is %d bytes", len(res.Message))
			}
		})
	}
}

// A Job that replaces one of the same key can be refused too. The companion
// of the removed Job is still there for a moment, and must not block the next
// good Job.
func TestJobChecker_ARefusedReplacementDoesNotBlockTheNextCheck(t *testing.T) {
	bad := []corev1.Toleration{{Key: "a", Operator: corev1.TolerationOpExists, Value: "not allowed"}}
	for _, finished := range []bool{false, true} {
		t.Run(map[bool]string{false: "pending", true: "retry"}[finished], func(t *testing.T) {
			e := newProxyEnv(t)
			p := e.running()
			off := time.Duration(0)
			checker := &jobChecker{Client: e.k8s, Reader: e.k8s, Now: func() time.Time { return time.Now().Add(off) }}
			in := proxyCheckInput(p, "edge-config", "h", "", synapsev1alpha1.ConfigCheckRequired, nil)
			check := func(in checkInput) checkResult {
				t.Helper()
				res, err := checker.Check(e.ctx, in)
				if err != nil {
					t.Fatalf("the check failed: %v", err)
				}
				return res
			}
			check(in)
			check(in) // the companion
			first := e.onlyCheckJob()
			if finished {
				e.ran(first, 2, "")
				off = checkNotRunRetry + time.Minute
			}
			refused := in
			refused.Tolerations = bad
			if res := check(refused); res.State != checkNotRun || !strings.HasPrefix(res.Message, refusedJobMessage) {
				t.Fatalf("result = %+v", res)
			}
			if jobs := e.checkJobs(); len(jobs) != 0 {
				t.Fatalf("Jobs left: %d", len(jobs))
			}
			off = 0

			for range 3 {
				if res := check(in); res.State != checkPending {
					t.Fatalf("result = %+v", res)
				}
			}
			collectGarbage(t, e.k8s, e.ns)
			check(in)
			job := e.onlyCheckJob()
			var cm corev1.ConfigMap
			if !e.get(job.Name, &cm) || !metav1.IsControlledBy(&cm, &job) {
				t.Errorf("the companion is not the new Job's: %v", cm.OwnerReferences)
			}
		})
	}
}

func TestRoutesCheck_ARefusedCheckJobFollowsThePolicy(t *testing.T) {
	for _, policy := range []synapsev1alpha1.ConfigCheckPolicy{synapsev1alpha1.ConfigCheckIfPossible, synapsev1alpha1.ConfigCheckRequired} {
		t.Run(string(policy), func(t *testing.T) {
			e := newProxyEnv(t)
			p := e.running(routesOptIn(policy))
			events := e.withRoutesChecker(real)
			old := e.routesFile(p)
			e.edit(p, absItemMounted())
			e.route(p, "new.example.com", nil)

			e.renderRoutes(p)
			e.renderRoutes(p)
			e.reloaded(p)

			written := strings.Contains(e.routesFile(p), "new.example.com")
			if want := policy == synapsev1alpha1.ConfigCheckIfPossible; written != want || !want && e.routesFile(p) != old {
				t.Errorf("the change was written: %v, want %v", written, want)
			}
			rc := p.Status.RoutesCheck
			held := policy == synapsev1alpha1.ConfigCheckRequired
			if rc == nil || !held && rc.Result != synapsev1alpha1.ConfigCheckNotRun || held && rc.Reason != ReasonCheckConfigNotRun {
				t.Errorf("status.routesCheck = %+v", rc)
			}
			if got := drain(events); !slices.ContainsFunc(got, func(line string) bool {
				return strings.Contains(line, ReasonCheckConfigNotRun) && strings.Contains(line, refusedJobMessage)
			}) {
				t.Errorf("events = %v", got)
			}
		})
	}
}

func TestProxy_ARefusedCheckJobHoldsTheConfigUnderRequired(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running(e.policy(synapsev1alpha1.ConfigCheckRequired))
	first := e.configSecretName()
	e.withChecker(real)
	e.edit(p, absItemMounted())

	e.reconcile(p)
	res := e.reconcile(p)

	if e.configSecretName() != first {
		t.Error("the config was applied without a check")
	}
	c := wantCondition(t, p, ConditionConfigValid, metav1.ConditionUnknown, ReasonCheckConfigNotRun)
	if !strings.Contains(c.Message, refusedJobMessage) {
		t.Errorf("message = %q", c.Message)
	}
	if res.RequeueAfter <= 0 || res.RequeueAfter > checkNotRunRetry {
		t.Errorf("requeue = %s", res.RequeueAfter)
	}
}

func TestProxy_ARefusedCheckJobHoldsTheConfigUnderIfPossible(t *testing.T) {
	e := newProxyEnv(t)
	p := e.running()
	deploy := e.deployment()
	first := e.configSecretName()
	e.withChecker(real)
	e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) {
		absItemMounted()(s)
		s.Logging = &synapsev1alpha1.LoggingSpec{Level: "debug"}
	})

	res, err := e.proxies.Reconcile(e.ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(p)})
	if err != nil {
		t.Errorf("proxy reconcile: %v", err)
	}
	if e.deployment().ResourceVersion != deploy.ResourceVersion {
		t.Error("the Deployment was written although the check Job was refused")
	}
	if err := e.k8s.Get(e.ctx, client.ObjectKeyFromObject(p), p); err != nil {
		t.Fatal(err)
	}
	c := wantCondition(t, p, ConditionConfigValid, metav1.ConditionUnknown, ReasonCheckConfigNotRun)
	if !strings.Contains(c.Message, refusedJobMessage) {
		t.Errorf("message = %q", c.Message)
	}
	if res.RequeueAfter <= 0 || res.RequeueAfter > checkNotRunRetry {
		t.Errorf("requeue = %s", res.RequeueAfter)
	}
	if st := p.Status.ConfigCheck; st != nil && st.Result == synapsev1alpha1.ConfigCheckNotRun {
		t.Errorf("status.configCheck = %+v", st)
	}

	e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) {
		s.Volumes = []corev1.Volume{rulesConfigMapVolume("rules")}
	})
	e.reconcile(p)
	job := e.onlyCheckJob()
	e.reconcile(p) // the candidate, which the pod needs
	e.ran(job, 0, "")
	e.reconcile(p)
	if e.configSecretName() == first {
		t.Error("the corrected config was not applied")
	}
}

func TestTenantStep_ARefusedCheckJobIsNoVerdict(t *testing.T) {
	for _, policy := range []synapsev1alpha1.ConfigCheckPolicy{synapsev1alpha1.ConfigCheckIfPossible, synapsev1alpha1.ConfigCheckRequired} {
		for name, passedBefore := range map[string]bool{"never passed": false, "passed before": true} {
			t.Run(string(policy)+" "+name, func(t *testing.T) {
				e := newProxyEnv(t)
				p, _ := e.tenantProxy(policy)
				e.tenantCM("tenant", page("<p>one</p>"))
				claims := []string{"a.example.com=tenant"}
				if passedBefore {
					e.ran(e.tenantCheck(p, claims...), 0, "")
					e.tenantRun(p, claims...)
				}
				e.edit(p, absItemMounted())
				ev := &objEvents{}

				_, m := e.tenantRunWith(p, ev, real, claims...)

				// Tenant pages that never passed are not used under any policy.
				want := 0
				if passedBefore {
					want = 1
				}
				if len(m.tenantPassed) != want {
					t.Errorf("sets in use = %v, want %d", passedNames(m), want)
				}
				if got := ev.reason(ReasonCheckConfigNotRun); !slices.ContainsFunc(got, func(line string) bool {
					return strings.Contains(line, refusedJobMessage)
				}) {
					t.Errorf("events = %v", got)
				}
			})
		}
	}
}

// The API server allows Bidirectional only to a privileged container. The
// proxy's and the agent's are privileged, and the check's is not.
func TestCheckInput_BidirectionalMountIsMirroredWithoutPropagation(t *testing.T) {
	bi, h2c := corev1.MountPropagationBidirectional, corev1.MountPropagationHostToContainer
	mount := func(p *corev1.MountPropagationMode) []corev1.VolumeMount {
		return []corev1.VolumeMount{{Name: "rules", MountPath: "/etc/synapse/rules", MountPropagation: p}}
	}
	volumes := []corev1.Volume{rulesConfigMapVolume("rules")}
	for _, c := range []struct{ in, want *corev1.MountPropagationMode }{{&bi, nil}, {&h2c, &h2c}, {nil, nil}} {
		user := mount(c.in)
		_, mirrored, _ := mirrorVolumes(volumes, user)
		if got := mirrored[0].MountPropagation; (got == nil) != (c.want == nil) || got != nil && *got != *c.want {
			t.Errorf("mirrored propagation of %v = %v", c.in, got)
		}
		if user[0].MountPropagation != c.in {
			t.Error("the user's mount was changed")
		}
	}

	e := newProxyEnv(t)
	p := e.running()
	checker := &jobChecker{Client: e.k8s, Reader: e.k8s, Now: real}
	proxyVolumes(volumes, mount(&bi))(&p.Spec)
	agent := nodeAgent(withVolumes(volumes, mount(&bi)))
	agent.Namespace = e.ns
	for _, in := range []checkInput{
		proxyCheckInput(p, "edge-config", "h", "", synapsev1alpha1.ConfigCheckIfPossible, nil),
		agentCheckInput(agent, "rh", "", synapsev1alpha1.ConfigCheckIfPossible, nil),
	} {
		res, err := checker.Check(e.ctx, in)
		if err != nil || res.State != checkPending {
			t.Errorf("%s: result = %+v, err = %v", in.Kind, res, err)
		}
	}
}
