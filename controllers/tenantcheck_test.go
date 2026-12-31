package controllers

import (
	"context"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

const tenantAnnotation = "synapse.gen0sec.com/response-pages-configmap"

func withTenants(policy synapsev1alpha1.ConfigCheckPolicy) func(*synapsev1alpha1.SynapseProxySpec) {
	return func(s *synapsev1alpha1.SynapseProxySpec) {
		s.ResponsePages = &synapsev1alpha1.ResponsePagesSpec{
			ConfigMapRef:          synapsev1alpha1.ObjectNameReference{Name: "pages"},
			Block:                 &synapsev1alpha1.ResponsePage{HTML: "block.html"},
			AllowTenantConfigMaps: true,
		}
		s.ConfigCheck = &synapsev1alpha1.ConfigCheckSpec{Policy: policy, Routes: true}
	}
}

// tenantProxy is a running proxy that admits tenant ConfigMaps, with the
// checker of the route controller and events that say what they are about.
func (e *proxyEnv) tenantProxy(policy synapsev1alpha1.ConfigCheckPolicy) (*synapsev1alpha1.SynapseProxy, *record.FakeRecorder) {
	e.t.Helper()
	e.globalPages()
	p := e.running(withTenants(synapsev1alpha1.ConfigCheckIfPossible))
	if policy != synapsev1alpha1.ConfigCheckIfPossible {
		e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) { s.ConfigCheck.Policy = policy })
	}
	events := e.withRoutesChecker(real)
	events.IncludeObject = true
	return p, events
}

func (e *proxyEnv) globalPages() {
	e.t.Helper()
	e.create(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: "pages"}, Data: page("<p>global</p>")})
}

func (e *proxyEnv) tenantCM(name string, data map[string]string) *corev1.ConfigMap {
	e.t.Helper()
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: name}, Data: data}
	e.create(cm)
	return cm
}

func (e *proxyEnv) setTenantCM(name string, data map[string]string) {
	e.t.Helper()
	var cm corev1.ConfigMap
	if !e.get(name, &cm) {
		e.t.Fatalf("no ConfigMap %s", name)
	}
	cm.Data = data
	if err := e.k8s.Update(e.ctx, &cm); err != nil {
		e.t.Fatal(err)
	}
}

func (e *proxyEnv) tenantJobs() []batchv1.Job {
	e.t.Helper()
	var list batchv1.JobList
	if err := e.k8s.List(e.ctx, &list, client.InNamespace(e.ns), client.MatchingLabels{proxyPartLabel: proxyPartTenantPagesCheck}); err != nil {
		e.t.Fatal(err)
	}
	return list.Items
}

func (e *proxyEnv) onlyTenantJob() batchv1.Job {
	e.t.Helper()
	jobs := e.tenantJobs()
	if len(jobs) != 1 {
		e.t.Fatalf("want one tenant pages check Job, have %d", len(jobs))
	}
	return jobs[0]
}

func (e *proxyEnv) ledger(p *synapsev1alpha1.SynapseProxy) tenantLedger {
	e.t.Helper()
	l, _, err := readTenantLedger(e.ctx, e.k8s, p)
	if err != nil {
		e.t.Fatal(err)
	}
	return l
}

// tenantRun is one render's tenant step, with each host claiming the
// ConfigMap named after it: "host=configmap".
func (e *proxyEnv) tenantRun(p *synapsev1alpha1.SynapseProxy, claims ...string) (*tenantStep, *renderModel) {
	e.t.Helper()
	return e.tenantRunWith(p, e.routes.Recorder, nil, claims...)
}

// tenantRunWith is tenantRun with its own recorder and clock.
func (e *proxyEnv) tenantRunWith(p *synapsev1alpha1.SynapseProxy, rec record.EventRecorder, now func() time.Time, claims ...string) (*tenantStep, *renderModel) {
	e.t.Helper()
	m := newRenderModel()
	m.hostTenantPages = map[string]tenantClaim{}
	for _, c := range claims {
		host, cm, _ := strings.Cut(c, "=")
		m.hosts[host] = map[string]*routeCfg{}
		m.hostTenantPages[host] = tenantClaim{cm: types.NamespacedName{Namespace: e.ns, Name: cm}, from: e.ns + "/" + host}
	}
	s := &tenantStep{client: e.k8s, reader: e.k8s, checker: e.routes.Checker, recorder: rec, proxy: p, now: now}
	if err := s.Run(e.ctx, m); err != nil {
		e.t.Fatalf("tenant step: %v", err)
	}
	return s, m
}

// tenantCheck starts the check of the next set and returns its Job, with the
// companion the first pass cannot have made.
func (e *proxyEnv) tenantCheck(p *synapsev1alpha1.SynapseProxy, claims ...string) batchv1.Job {
	e.t.Helper()
	e.tenantRun(p, claims...)
	job := e.onlyTenantJob()
	e.tenantRun(p, claims...)
	return job
}

func passedNames(m *renderModel) []string {
	var out []string
	for _, s := range m.tenantPassed {
		out = append(out, s.Name)
	}
	return out
}

func page(html string) map[string]string { return map[string]string{"block.html": html} }

func TestTenantStep_ABadTemplateFailsOnlyThatTenant(t *testing.T) {
	e := newProxyEnv(t)
	p, events := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	e.tenantCM("aaa-bad", page("<p>{{ nope"))
	e.tenantCM("bbb-good", page("<p>fine</p>"))
	claims := []string{"a.example.com=aaa-bad", "b.example.com=bbb-good"}

	e.ran(e.tenantCheck(p, claims...), 1, "error: bad template\n")
	e.tenantRun(p, claims...)
	e.tenantRun(p, claims...)
	e.ran(e.newTenantJob(), 0, "")
	_, m := e.tenantRun(p, claims...)

	l := e.ledger(p)
	if got := l[e.ns+"/aaa-bad"]; got.Result != "Failed" || got.Key == "" {
		t.Errorf("aaa-bad is %+v", got)
	}
	if got := l[e.ns+"/bbb-good"]; got.Result != "Passed" || got.Key == "" || got.Hash == "" {
		t.Errorf("bbb-good is %+v", got)
	}
	if got := passedNames(m); len(got) != 1 || got[0] != "bbb-good" {
		t.Fatalf("passed sets = %v, want only bbb-good", got)
	}
	ps := m.tenantPassed[0]
	if ps.Namespace != e.ns || ps.ID != tenantPageID(e.ns, "bbb-good") || len(ps.Hosts) != 1 || ps.Hosts[0] != "b.example.com" {
		t.Errorf("passed set = %+v", ps)
	}
	if got := string(ps.Set.Files["page.tenant."+ps.ID+".block.html"]); got != "<p>fine</p>" {
		t.Errorf("the passed set holds %q", got)
	}
	var fails []string
	for _, ev := range drain(events) {
		if strings.Contains(ev, "Warning CheckConfigFailed") {
			fails = append(fails, ev)
		}
	}
	if len(fails) != 2 {
		t.Fatalf("failure Warnings = %v, want one on aaa-bad and one on the proxy", fails)
	}
	for _, f := range fails {
		if strings.Contains(f, "bbb-good") {
			t.Errorf("a failure Warning names the good set: %s", f)
		}
	}
}

const checkMarker = "MARKER-admin-config-detail"

func TestTenantStep_CheckOutputStaysOffTenantObjects(t *testing.T) {
	e := newProxyEnv(t)
	p, _ := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	e.tenantCM("bad", page("<p>x</p>"))
	claims := []string{"a.example.com=bad"}
	events := &objEvents{}

	e.tenantRunWith(p, events, nil, claims...)
	job := e.onlyTenantJob()
	e.tenantRunWith(p, events, nil, claims...)
	e.ran(job, 1, "error: "+checkMarker+"\n")
	e.tenantRunWith(p, events, nil, claims...)

	markerOnlyOnProxy(t, e, p, events, "CheckConfigFailed")
	if got := ledgerResult(e.ledger(p), e.ns+"/bad"); got != "Failed" {
		t.Errorf("the verdict is %q", got)
	}
}

// markerOnlyOnProxy asserts that the events of reason carry checkMarker on
// the proxy and on no tenant object, and that the ledger holds none of it.
func markerOnlyOnProxy(t *testing.T, e *proxyEnv, p *synapsev1alpha1.SynapseProxy, events *objEvents, reason string) {
	t.Helper()
	failed := events.reason(reason)
	var onCM, onProxy []string
	for _, ev := range failed {
		switch {
		case strings.HasPrefix(ev, e.ns+"/bad "):
			onCM = append(onCM, ev)
		case strings.HasPrefix(ev, p.Namespace+"/"+p.Name+" "):
			onProxy = append(onProxy, ev)
		}
	}
	if len(onCM) != 1 || strings.Contains(onCM[0], checkMarker) {
		t.Errorf("events on the tenant ConfigMap = %v, want one without the check output", onCM)
	}
	if len(onProxy) != 1 || !strings.Contains(onProxy[0], checkMarker) {
		t.Errorf("events on the proxy = %v, want one with the check output", onProxy)
	}
	var ledger corev1.ConfigMap
	if !e.get(proxyTenantPagesName(p).Name, &ledger) {
		t.Fatal("no ledger")
	}
	for k, v := range ledger.Data {
		if strings.Contains(v, checkMarker) {
			t.Errorf("the ledger key %s holds the check output: %s", k, v)
		}
	}
}

func TestTenantStep_NotRunOutputStaysOffTenantObjects(t *testing.T) {
	e := newProxyEnv(t)
	p, _ := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	e.tenantCM("bad", page("<p>x</p>"))
	events := &objEvents{}
	m := newRenderModel()
	m.hosts["a.example.com"] = map[string]*routeCfg{}
	m.hostTenantPages = map[string]tenantClaim{"a.example.com": {cm: types.NamespacedName{Namespace: e.ns, Name: "bad"}, from: e.ns + "/a"}}
	s := &tenantStep{client: e.k8s, reader: e.k8s, recorder: events, proxy: p,
		checker: stubChecker{checkResult{State: checkNotRun, Message: "the check Job failed: " + checkMarker}}}
	if err := s.Run(e.ctx, m); err != nil {
		t.Fatal(err)
	}
	markerOnlyOnProxy(t, e, p, events, "CheckConfigNotRun")
}

type stubChecker struct{ res checkResult }

func (c stubChecker) Check(context.Context, checkInput) (checkResult, error) { return c.res, nil }

func TestTenantStep_ASetThatDoesNotRunDoesNotBlockTheOthers(t *testing.T) {
	e := newProxyEnv(t)
	p, _ := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	e.tenantCM("aaa-crash", page("<p>a</p>"))
	e.tenantCM("zzz-fresh", page("<p>z</p>"))
	claims := []string{"a.example.com=aaa-crash", "z.example.com=zzz-fresh"}
	t0 := time.Now()
	var off time.Duration
	now := func() time.Time { return t0.Add(off) }
	e.routes.Checker.(*jobChecker).Now = now
	run := func(d time.Duration) *renderModel {
		off = d
		_, m := e.tenantRunWith(p, e.routes.Recorder, now, claims...)
		return m
	}

	crash := e.tenantCheck(p, claims...)
	e.ran(crash, 2, "")
	run(0)
	fresh := e.onlyTenantJob()
	if fresh.Name == crash.Name {
		t.Fatalf("the set that did not run still holds the Job slot: %s", fresh.Name)
	}
	run(10 * time.Second)
	run(20 * time.Second)
	if got := e.onlyTenantJob(); got.Name != fresh.Name {
		t.Fatalf("the set that did not run took the Job slot back: %s", got.Name)
	}
	e.ran(fresh, 0, "")
	m := run(30 * time.Second)
	if got := passedNames(m); len(got) != 1 || got[0] != "zzz-fresh" {
		t.Fatalf("passed sets = %v, want only zzz-fresh", got)
	}

	run(checkNotRunRetry + time.Minute)
	if got := e.onlyTenantJob(); got.Name == fresh.Name {
		t.Errorf("the set that did not run was not tried again after %s", checkNotRunRetry)
	}
}

func TestTenantStep_AWarningGoesOnTheConfigMapOrTheProxy(t *testing.T) {
	events := &objEvents{}
	p := &synapsev1alpha1.SynapseProxy{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "edge"}}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "tenant"}}
	s := &tenantStep{recorder: events, proxy: p}
	s.warn(cm, "OnCM", "x")
	s.warn(nil, "OnProxy", "x")
	if got := events.reason("OnCM"); len(got) != 1 || !strings.HasPrefix(got[0], "ns/tenant ") {
		t.Errorf("events on the ConfigMap: %v", got)
	}
	if got := events.reason("OnProxy"); len(got) != 1 || !strings.HasPrefix(got[0], "ns/edge ") {
		t.Errorf("events on the proxy: %v", got)
	}
}

// newTenantJob is the one tenant check Job that is not finished yet.
func (e *proxyEnv) newTenantJob() batchv1.Job {
	e.t.Helper()
	for _, j := range e.tenantJobs() {
		var pod corev1.Pod
		if !e.get(j.Name+"-pod", &pod) {
			return j
		}
	}
	e.t.Fatal("no tenant check Job without a verdict")
	return batchv1.Job{}
}

func TestTenantStep_AFailedVerdictOutlivesItsJobAndIsNotRun_Again(t *testing.T) {
	e := newProxyEnv(t)
	p, events := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	e.tenantCM("bad", page("<p>x</p>"))
	claims := []string{"a.example.com=bad"}
	job := e.tenantCheck(p, claims...)
	e.ran(job, 1, "error: nope\n")
	e.tenantRun(p, claims...)
	drain(events)

	if err := e.k8s.Delete(e.ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		_, m := e.tenantRun(p, claims...)
		if len(m.tenantPassed) != 0 {
			t.Fatalf("a failed set is in use: %v", passedNames(m))
		}
	}
	if n := len(e.tenantJobs()); n != 0 {
		t.Errorf("a failed set was checked again: %d Jobs", n)
	}
	if got := ledgerResult(e.ledger(p), e.ns+"/bad"); got != "Failed" {
		t.Errorf("the verdict is %q", got)
	}
	if got := drain(events); hasEvent(got, "CheckConfigFailed") {
		t.Errorf("a standing refusal was warned again: %v", got)
	}
}

func ledgerResult(l tenantLedger, key string) string { return l[key].Result }

func TestTenantStep_APassedVerdictIsKeptAndAChangedSetIsCheckedAgain(t *testing.T) {
	e := newProxyEnv(t)
	p, _ := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	e.tenantCM("tenant", page("<p>one</p>"))
	claims := []string{"a.example.com=tenant"}
	e.ran(e.tenantCheck(p, claims...), 0, "")
	_, m := e.tenantRun(p, claims...)
	if got := passedNames(m); len(got) != 1 {
		t.Fatalf("passed = %v", got)
	}
	first := e.ledger(p)[e.ns+"/tenant"]

	for range 2 {
		_, m = e.tenantRun(p, claims...)
		if len(m.tenantPassed) != 1 {
			t.Fatal("a passed set went out of use")
		}
	}
	if n := len(e.tenantJobs()); n != 1 {
		t.Errorf("a passed set was checked again: %d Jobs", n)
	}

	e.setTenantCM("tenant", page("<p>two</p>"))
	_, m = e.tenantRun(p, claims...)
	if len(m.tenantPassed) != 0 {
		t.Errorf("content that was not checked is in use: %v", passedNames(m))
	}
	changed := e.ledger(p)[e.ns+"/tenant"]
	if changed.Hash == first.Hash || changed.Result != "" {
		t.Errorf("entry after the change = %+v, before %+v", changed, first)
	}
	if n := len(e.tenantJobs()); n != 1 {
		t.Fatalf("want one Job for the new content, have %d", n)
	}
	job := e.onlyTenantJob()
	if job.Annotations[checkKeyAnnotation] == first.Key {
		t.Error("the new content kept the old check key")
	}
	e.tenantRun(p, claims...)
	e.ran(job, 0, "")
	if _, m = e.tenantRun(p, claims...); len(m.tenantPassed) != 1 {
		t.Errorf("the changed set did not pass: %v", e.ledger(p))
	}
}

func TestTenantStep_ANewImageChecksPassedSetsInTheBackgroundAndKeepsThemUntilOneFails(t *testing.T) {
	e := newProxyEnv(t)
	p, _ := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	e.tenantCM("tenant", page("<p>one</p>"))
	claims := []string{"a.example.com=tenant"}
	e.ran(e.tenantCheck(p, claims...), 0, "")
	e.tenantRun(p, claims...)
	old := e.ledger(p)[e.ns+"/tenant"]

	e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) { s.Image = "example.test/synapse:2.0.0" })
	_, m := e.tenantRun(p, claims...)
	job := e.onlyTenantJob()
	if job.Annotations[checkKeyAnnotation] == old.Key {
		t.Fatal("a new image did not start a new check")
	}
	if len(m.tenantPassed) != 1 {
		t.Error("the set went out of use while it is checked again")
	}
	e.tenantRun(p, claims...)
	e.ran(job, 1, "error: new image refuses it\n")
	_, m = e.tenantRun(p, claims...)
	if len(m.tenantPassed) != 0 {
		t.Error("the set stayed in use after its check failed")
	}
	if got := e.ledger(p)[e.ns+"/tenant"].Result; got != "Failed" {
		t.Errorf("the verdict is %q", got)
	}
}

// passedThenNotRun leaves a set that passed under the old image and whose
// re-check under a new image did not run.
func (e *proxyEnv) passedThenNotRun(p *synapsev1alpha1.SynapseProxy, claims []string, now func() time.Time) {
	e.t.Helper()
	e.ran(e.tenantCheck(p, claims...), 0, "")
	e.tenantRun(p, claims...)
	e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) { s.Image = "example.test/synapse:2.0.0" })
	e.tenantRunWith(p, e.routes.Recorder, now, claims...)
	e.ran(e.onlyTenantJob(), 2, "")
}

func TestTenantStep_APassedSetStaysInUseWhenItsNewCheckDoesNotRun(t *testing.T) {
	e := newProxyEnv(t)
	p, rec := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	e.tenantCM("tenant", page("<p>one</p>"))
	claims := []string{"a.example.com=tenant"}
	t0 := time.Now()
	off := time.Duration(0)
	now := func() time.Time { return t0.Add(off) }
	e.routes.Checker.(*jobChecker).Now = now
	e.passedThenNotRun(p, claims, now)
	job := e.onlyTenantJob()

	s, m := e.tenantRunWith(p, rec, now, claims...)
	if len(m.tenantPassed) != 1 {
		t.Fatal("the set went out of use because its new check did not run")
	}
	if s.Requeue <= 0 {
		t.Error("no retry is scheduled")
	}
	if got := e.ledger(p)[e.ns+"/tenant"].Result; got != "Passed" {
		t.Errorf("the verdict is %q, want Passed kept", got)
	}
	off = time.Minute
	s, m = e.tenantRunWith(p, rec, now, claims...)
	if len(m.tenantPassed) != 1 {
		t.Error("the set went out of use during the backoff")
	}
	if got := e.onlyTenantJob(); got.UID != job.UID {
		t.Error("the check was started again inside the backoff")
	}
	if s.Requeue <= 0 || s.Requeue >= checkNotRunRetry {
		t.Errorf("requeue %s is not the rest of the backoff", s.Requeue)
	}

	off = checkNotRunRetry + time.Minute
	_, m = e.tenantRunWith(p, rec, now, claims...)
	if len(m.tenantPassed) != 1 {
		t.Error("the set went out of use when its retry came due")
	}
	if got := e.onlyTenantJob(); got.UID == job.UID {
		t.Error("the check was not tried again after the backoff")
	}
}

func TestTenantStep_TheNotRunEventSaysWhetherThePagesStayInUse(t *testing.T) {
	proxyEvent := func(e *proxyEnv, p *synapsev1alpha1.SynapseProxy, ev *objEvents) string {
		var out []string
		for _, got := range ev.reason(ReasonCheckConfigNotRun) {
			if strings.HasPrefix(got, p.Namespace+"/"+p.Name+" ") {
				out = append(out, got)
			}
		}
		if len(out) != 1 {
			t.Fatalf("events on the proxy = %v, want one", out)
		}
		return out[0]
	}
	run := func(e *proxyEnv, p *synapsev1alpha1.SynapseProxy, ev *objEvents) {
		m := newRenderModel()
		m.hosts["a.example.com"] = map[string]*routeCfg{}
		m.hostTenantPages = map[string]tenantClaim{"a.example.com": {cm: types.NamespacedName{Namespace: e.ns, Name: "tenant"}, from: e.ns + "/a"}}
		s := &tenantStep{client: e.k8s, reader: e.k8s, recorder: ev, proxy: p,
			checker: stubChecker{checkResult{State: checkNotRun, Message: "the check Job failed"}}}
		if err := s.Run(e.ctx, m); err != nil {
			t.Fatal(err)
		}
	}

	e := newProxyEnv(t)
	p, _ := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	e.tenantCM("tenant", page("<p>one</p>"))
	ev := &objEvents{}
	run(e, p, ev)
	if got := proxyEvent(e, p, ev); !strings.Contains(got, "could not be checked and are not used") {
		t.Errorf("never passed: %q", got)
	}

	e = newProxyEnv(t)
	p, _ = e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	e.tenantCM("tenant", page("<p>one</p>"))
	claims := []string{"a.example.com=tenant"}
	e.ran(e.tenantCheck(p, claims...), 0, "")
	e.tenantRun(p, claims...)
	e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) { s.Image = "example.test/synapse:2.0.0" })
	ev = &objEvents{}
	run(e, p, ev)
	got := proxyEvent(e, p, ev)
	if !strings.Contains(got, "could not be checked again; the pages that passed before stay in use") || strings.Contains(got, "are not used") {
		t.Errorf("passed before: %q", got)
	}
}

func TestTenantStep_APassedSetKeptThroughNotRunIsDroppedWhenItsRetryFails(t *testing.T) {
	e := newProxyEnv(t)
	p, rec := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	e.tenantCM("tenant", page("<p>one</p>"))
	claims := []string{"a.example.com=tenant"}
	t0 := time.Now()
	off := time.Duration(0)
	now := func() time.Time { return t0.Add(off) }
	e.routes.Checker.(*jobChecker).Now = now
	e.passedThenNotRun(p, claims, now)
	if _, m := e.tenantRunWith(p, rec, now, claims...); len(m.tenantPassed) != 1 {
		t.Fatal("the set went out of use before its retry")
	}

	old := e.onlyTenantJob()
	if err := e.k8s.Delete(e.ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: e.ns, Name: old.Name + "-pod"}}); err != nil {
		t.Fatal(err)
	}
	off = checkNotRunRetry + time.Minute
	e.tenantRunWith(p, rec, now, claims...)
	off = 0
	e.tenantRunWith(p, rec, now, claims...)
	e.ran(e.onlyTenantJob(), 1, "error: new image refuses it\n")
	_, m := e.tenantRunWith(p, rec, now, claims...)
	if len(m.tenantPassed) != 0 {
		t.Error("the set stayed in use after its check failed")
	}
	if got := e.ledger(p)[e.ns+"/tenant"].Result; got != "Failed" {
		t.Errorf("the verdict is %q, want Failed", got)
	}
}

func TestTenantStep_APassedSetWithChangedPagesIsNotUsedWhenItsCheckDoesNotRun(t *testing.T) {
	e := newProxyEnv(t)
	p, rec := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	e.tenantCM("tenant", page("<p>one</p>"))
	claims := []string{"a.example.com=tenant"}
	now := time.Now
	e.ran(e.tenantCheck(p, claims...), 0, "")
	e.tenantRun(p, claims...)
	e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) { s.Image = "example.test/synapse:2.0.0" })
	e.setTenantCM("tenant", page("<p>two</p>"))
	e.tenantRunWith(p, rec, now, claims...)
	e.ran(e.onlyTenantJob(), 2, "")

	_, m := e.tenantRunWith(p, rec, now, claims...)
	if len(m.tenantPassed) != 0 {
		t.Errorf("pages that never passed are in use: %v", passedNames(m))
	}
	if got := e.ledger(p)[e.ns+"/tenant"].Result; got == "Passed" {
		t.Error("the old verdict was kept for other pages")
	}
}

func TestTenantStep_ASetThatNeverPassedIsNotUsedWhenItsCheckDoesNotRun(t *testing.T) {
	e := newProxyEnv(t)
	p, rec := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	e.tenantCM("tenant", page("<p>one</p>"))
	claims := []string{"a.example.com=tenant"}
	e.ran(e.tenantCheck(p, claims...), 2, "")
	_, m := e.tenantRunWith(p, rec, time.Now, claims...)
	if len(m.tenantPassed) != 0 {
		t.Errorf("a set that never passed is in use: %v", passedNames(m))
	}
	if got := e.ledger(p)[e.ns+"/tenant"].Result; got != "NotRun" {
		t.Errorf("the verdict is %q, want NotRun", got)
	}
}

func TestTenantStep_OnlyOneJobRunsAtATime(t *testing.T) {
	e := newProxyEnv(t)
	p, _ := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	e.tenantCM("aaa", page("<p>a</p>"))
	e.tenantCM("bbb", page("<p>b</p>"))
	claims := []string{"a.example.com=aaa", "b.example.com=bbb"}

	var s *tenantStep
	var m *renderModel
	for range 3 {
		s, m = e.tenantRun(p, claims...)
	}
	if n := len(e.tenantJobs()); n != 1 {
		t.Fatalf("%d Jobs for two pending sets, want 1", n)
	}
	if len(m.tenantPassed) != 0 {
		t.Errorf("a set that was not checked is in use: %v", passedNames(m))
	}
	if s.Requeue <= 0 {
		t.Error("a pending check is not looked at again")
	}
	e.ran(e.onlyTenantJob(), 0, "")
	e.tenantRun(p, claims...)
	if len(e.tenantJobs()) != 1 || !strings.HasPrefix(e.onlyTenantJob().Annotations[checkKeyAnnotation], "") {
		t.Fatal("the second set did not take the place of the first")
	}
	if got := e.ledger(p)[e.ns+"/aaa"].Result; got != "Passed" {
		t.Errorf("aaa is %q", got)
	}
}

func TestTenantStep_IfPossibleWithNoVerdictAdmitsNothing(t *testing.T) {
	e := newProxyEnv(t)
	p, _ := e.tenantProxy(synapsev1alpha1.ConfigCheckIfPossible)
	e.tenantCM("tenant", page("<p>x</p>"))
	claims := []string{"a.example.com=tenant"}
	e.ran(e.tenantCheck(p, claims...), 137, "")
	s, m := e.tenantRun(p, claims...)
	if len(m.tenantPassed) != 0 {
		t.Errorf("a set with no verdict is in use under IfPossible: %v", passedNames(m))
	}
	if got := e.ledger(p)[e.ns+"/tenant"].Result; got == "Passed" {
		t.Errorf("the ledger says %q", got)
	}
	if s.Requeue <= 0 {
		t.Error("a check that gave no verdict is not tried again")
	}
}

func TestTenantStep_TheCheckJobMountsNoCertificateOrStickyKey(t *testing.T) {
	e := newProxyEnv(t)
	p, _ := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	e.tenantCM("tenant", page("<p>x</p>"))
	job := e.tenantCheck(p, "a.example.com=tenant")
	var names []string
	for _, v := range job.Spec.Template.Spec.Volumes {
		names = append(names, v.Name)
	}
	if len(names) != 2 || names[0] != "config" || names[1] != "upstreams" {
		t.Errorf("volumes = %v, want the config and the stub routes only", names)
	}
	if job.Labels[proxyPartLabel] != proxyPartTenantPagesCheck || !strings.Contains(job.Name, "-tchk-") {
		t.Errorf("Job %s has labels %v", job.Name, job.Labels)
	}
	var stub corev1.ConfigMap
	if !e.get(job.Name, &stub) {
		t.Fatal("no stub routes ConfigMap")
	}
	if !strings.Contains(stub.Data[UpstreamsKey], tenantPageID(e.ns, "tenant")+".check.invalid") {
		t.Errorf("the stub routes file does not name the tenant host:\n%s", stub.Data[UpstreamsKey])
	}
	if _, ok := stub.Data["page.tenant."+tenantPageID(e.ns, "tenant")+".block.html"]; !ok {
		t.Errorf("the stub does not hold the tenant page: %v", stub.Data)
	}
}

func TestTenantStep_AProblemWithTheConfigMapDropsTheSetAndWarnsOnce(t *testing.T) {
	huge := strings.Repeat("x", tenantPagesLimit+1)
	for name, tc := range map[string]struct {
		data   map[string]string
		reason string
	}{
		"missing":      {nil, ReasonResponsePagesSourceNotFound},
		"no known key": {map[string]string{"readme.md": "x"}, ReasonResponsePagesKeyNotFound},
		"too large":    {page(huge), ReasonResponsePagesTooLarge},
	} {
		t.Run(name, func(t *testing.T) {
			e := newProxyEnv(t)
			p, events := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
			if tc.data != nil {
				e.tenantCM("tenant", tc.data)
			}
			if err := writeTenantLedger(e.ctx, e.k8s, p, tenantLedger{e.ns + "/tenant": {Hash: "old", Key: "k", Result: "Passed"}}); err != nil {
				t.Fatal(err)
			}
			_, m := e.tenantRun(p, "a.example.com=tenant")
			if len(m.tenantPassed) != 0 || len(e.tenantJobs()) != 0 {
				t.Errorf("a set with a problem was used or checked: %v, %d Jobs", passedNames(m), len(e.tenantJobs()))
			}
			if l := e.ledger(p); len(l) != 0 {
				t.Errorf("the ledger keeps %v", l)
			}
			var cm corev1.ConfigMap
			if e.get(proxyTenantPagesName(p).Name, &cm) {
				t.Error("an empty ledger is kept")
			}
			var warned int
			for _, ev := range drain(events) {
				if strings.Contains(ev, "Warning "+tc.reason) && strings.Contains(ev, e.ns+"/tenant") {
					warned++
				}
			}
			if warned != 1 {
				t.Errorf("%d Warnings %s, want 1", warned, tc.reason)
			}
		})
	}
}

func TestTenantStep_UnknownKeysAreIgnoredAndListedInOneWarning(t *testing.T) {
	e := newProxyEnv(t)
	p, events := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	e.tenantCM("tenant", map[string]string{"block.html": "<p>x</p>", "readme.md": "x", "block.css": "y"})
	e.tenantRun(p, "a.example.com=tenant", "b.example.com=tenant")
	if n := len(e.tenantJobs()); n != 1 {
		t.Fatalf("%d Jobs, want the set checked", n)
	}
	var got []string
	for _, ev := range drain(events) {
		if strings.Contains(ev, "Warning ") && strings.Contains(ev, "readme.md") {
			got = append(got, ev)
		}
	}
	if len(got) != 1 || !strings.Contains(got[0], "block.css") {
		t.Errorf("Warnings about unknown keys = %v", got)
	}
}

func TestTenantStep_TheLedgerNamesTheProxyAndHoldsNoVerdictInStatus(t *testing.T) {
	e := newProxyEnv(t)
	p, _ := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	e.tenantCM("tenant", page("<p>x</p>"))
	e.ran(e.tenantCheck(p, "a.example.com=tenant"), 0, "")
	e.tenantRun(p, "a.example.com=tenant")
	var cm corev1.ConfigMap
	if !e.get("edge-tenant-pages", &cm) || !metav1.IsControlledBy(&cm, p) {
		t.Fatalf("no ledger controlled by the proxy: %+v", cm.ObjectMeta)
	}
	e.reloaded(p)
	if p.Status.RoutesCheck != nil && strings.Contains(p.Status.RoutesCheck.Message, "pages") {
		t.Errorf("a tenant verdict is in the status: %+v", p.Status.RoutesCheck)
	}
}

func claimRoute(e *proxyEnv, p *synapsev1alpha1.SynapseProxy, host string, ann map[string]string) {
	e.t.Helper()
	e.route(p, host, ann)
}

func TestTenantClaim_AConfigMapOfAnotherNamespaceIsRefused(t *testing.T) {
	for _, value := range []string{"other/tenant", "/tenant", "a/b/c", "Bad_Name"} {
		t.Run(value, func(t *testing.T) {
			e := newProxyEnv(t)
			p, events := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
			e.tenantCM("tenant", page("<p>x</p>"))
			claimRoute(e, p, "a.example.com", map[string]string{tenantAnnotation: value})
			e.renderRoutes(p)
			if len(e.tenantJobs()) != 0 || len(e.ledger(p)) != 0 {
				t.Errorf("a refused name was checked: %d Jobs, ledger %v", len(e.tenantJobs()), e.ledger(p))
			}
			if got := drain(events); !hasEvent(got, "Warning ResponsePagesConfigMapRefused") || !hasEvent(got, value) {
				t.Errorf("no Warning about %q: %v", value, got)
			}
		})
	}
}

func TestTenantClaim_ResponsePagesWinsWithAWarning(t *testing.T) {
	e := newProxyEnv(t)
	p, events := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) {
		s.ResponsePages.Sets = []synapsev1alpha1.ResponsePageSet{{Name: "strict", Block: &synapsev1alpha1.ResponsePage{HTML: "block.html"}}}
	})
	e.tenantCM("tenant", page("<p>x</p>"))
	claimRoute(e, p, "a.example.com", map[string]string{"synapse.gen0sec.com/response-pages": "strict", tenantAnnotation: "tenant"})
	e.renderRoutes(p)
	if len(e.tenantJobs()) != 0 || len(e.ledger(p)) != 0 {
		t.Errorf("the ConfigMap was used next to a named set: %d Jobs", len(e.tenantJobs()))
	}
	if got := drain(events); !hasEvent(got, "Warning ResponsePagesConfigMapIgnored") {
		t.Errorf("no Warning that response-pages wins: %v", got)
	}
}

func TestTenantClaim_ARouteOfTheOwnNamespaceIsCheckedAndRecorded(t *testing.T) {
	e := newProxyEnv(t)
	p, _ := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	e.tenantCM("tenant", page("<p>x</p>"))
	claimRoute(e, p, "a.example.com", map[string]string{tenantAnnotation: "tenant"})
	res, err := e.routes.Reconcile(e.ctx, reqFor(p))
	if err != nil {
		t.Fatal(err)
	}
	if res.RequeueAfter <= 0 {
		t.Error("a pending tenant check is not looked at again")
	}
	e.renderRoutes(p)
	e.ran(e.onlyTenantJob(), 0, "")
	e.renderRoutes(p)
	if got := e.ledger(p)[e.ns+"/tenant"].Result; got != "Passed" {
		t.Errorf("ledger = %v", e.ledger(p))
	}
}

func TestTenantClaim_ANamespaceThatDoesNotOwnTheHostIsRefused(t *testing.T) {
	events := &objEvents{}
	r := &IngressReconciler{Recorder: events, TenantPages: func(context.Context, *renderModel) error { return nil }}
	m := newRenderModel()
	m.noteHostOwner("a.example.com", "owner")
	ing := routedIngress("intruder", nil, "a.example.com")
	ing.Namespace = "other"
	r.claimResponsePages(m, ing, "a.example.com", annSettings{tenantPages: "tenant"})
	if len(m.hostTenantPages) != 0 {
		t.Errorf("a namespace that does not own the host chose its pages: %v", m.hostTenantPages)
	}
	if got := events.reason("ResponsePagesConfigMapNotOwner"); len(got) != 1 || !strings.Contains(got[0], "other/intruder") || !strings.Contains(got[0], "namespace owner") {
		t.Errorf("ResponsePagesConfigMapNotOwner events: %v", got)
	}
}

func TestTenantClaim_AnIngressOfAnotherNamespaceNeverReachesTheLedger(t *testing.T) {
	e := newProxyEnv(t)
	p, _ := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	claimRoute(e, p, "a.example.com", nil)
	other := "zz-" + e.ns
	e.create(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: other}})
	e.create(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: other, Name: "tenant"}, Data: page("<p>y</p>")})
	ing := routedIngress("intruder", ptr(e.ns+"-class"), "a.example.com")
	ing.Namespace = other
	ing.Spec.Rules[0].HTTP.Paths[0].Path = "/other"
	prefix := networkingv1.PathTypePrefix
	ing.Spec.Rules[0].HTTP.Paths[0].PathType = &prefix
	ing.Annotations = map[string]string{tenantAnnotation: "tenant"}
	e.create(ing)
	e.renderRoutes(p)
	if len(e.tenantJobs()) != 0 || len(e.ledger(p)) != 0 {
		t.Errorf("a namespace that does not own the host chose its pages: %d Jobs, ledger %v", len(e.tenantJobs()), e.ledger(p))
	}
}

func TestTenantPages_SwitchOffCreatesNothingAndNeedsNoOutputChange(t *testing.T) {
	e := newProxyEnv(t)
	e.globalPages()
	p := e.running(func(s *synapsev1alpha1.SynapseProxySpec) {
		withTenants(synapsev1alpha1.ConfigCheckIfPossible)(s)
		s.ResponsePages.AllowTenantConfigMaps = false
	})
	events := e.withRoutesChecker(real)
	e.tenantCM("tenant", page("<p>x</p>"))
	e.route(p, "a.example.com", map[string]string{tenantAnnotation: "tenant"})
	e.renderRoutes(p)
	e.renderRoutes(p)
	if len(e.tenantJobs()) != 0 || len(e.ledger(p)) != 0 {
		t.Error("the switch off created a Job or a ledger")
	}
	if got := drain(events); !hasEvent(got, "Warning ResponsePagesConfigMapNotAllowed") {
		t.Errorf("no Warning that the switch is off: %v", got)
	}
}

func TestTenantPages_SwitchingOffRemovesTheLedgerAndTheJobs(t *testing.T) {
	e := newProxyEnv(t)
	p, _ := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
	e.tenantCM("tenant", page("<p>x</p>"))
	e.route(p, "a.example.com", map[string]string{tenantAnnotation: "tenant"})
	e.renderRoutes(p)
	e.renderRoutes(p)
	e.ran(e.onlyTenantJob(), 0, "")
	e.renderRoutes(p)
	if len(e.ledger(p)) != 1 || len(e.tenantJobs()) != 1 {
		t.Fatalf("setup: ledger %v, %d Jobs", e.ledger(p), len(e.tenantJobs()))
	}

	e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) { s.ResponsePages.AllowTenantConfigMaps = false })
	e.renderRoutes(p)
	var cm corev1.ConfigMap
	if e.get("edge-tenant-pages", &cm) {
		t.Error("the ledger stays")
	}
	for _, j := range e.tenantJobs() {
		if j.DeletionTimestamp.IsZero() {
			t.Errorf("Job %s stays", j.Name)
		}
	}
}

func reqFor(p *synapsev1alpha1.SynapseProxy) ctrl.Request {
	return ctrl.Request{NamespacedName: client.ObjectKeyFromObject(p)}
}

type countingChecker struct {
	state checkState
	calls int
}

func (c *countingChecker) Check(context.Context, checkInput) (checkResult, error) {
	c.calls++
	return checkResult{State: c.state}, nil
}

// ledgerRun is one tenant step against c, a minute after the last not-run
// result of at, so the backoff is still running.
func (e *proxyEnv) ledgerRun(p *synapsev1alpha1.SynapseProxy, c Checker, at time.Time) *renderModel {
	e.t.Helper()
	routes := e.routes.Checker
	e.routes.Checker = c
	defer func() { e.routes.Checker = routes }()
	_, m := e.tenantRunWith(p, e.routes.Recorder, func() time.Time { return at }, "a.example.com=tenant")
	return m
}

func TestTenantStep_ANotRunEntryAndItsPodInputs(t *testing.T) {
	t0 := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	changes := map[string]func(*synapsev1alpha1.SynapseProxySpec){
		"node selector": func(s *synapsev1alpha1.SynapseProxySpec) { s.NodeSelector = map[string]string{"pool": "edge"} },
		"pull secret": func(s *synapsev1alpha1.SynapseProxySpec) {
			s.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "registry"}}
		},
	}
	for _, passedBefore := range []bool{false, true} {
		setup := func(t *testing.T) (*proxyEnv, *synapsev1alpha1.SynapseProxy, *countingChecker) {
			e := newProxyEnv(t)
			p, _ := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
			e.tenantCM("tenant", page("<p>one</p>"))
			c := &countingChecker{state: checkPassed}
			if passedBefore {
				e.ledgerRun(p, c, t0)
				e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) { s.Image = "example.test/synapse:2.0.0" })
			}
			c.state, c.calls = checkNotRun, 0
			e.ledgerRun(p, c, t0)
			return e, p, c
		}
		path := "never passed"
		if passedBefore {
			path = "passed before"
		}
		for name, change := range changes {
			t.Run(path+", changed "+name, func(t *testing.T) {
				e, p, c := setup(t)
				e.edit(p, change)
				e.ledgerRun(p, c, t0.Add(time.Minute))
				if c.calls != 2 {
					t.Fatalf("checks = %d, want 2: the change did not end the wait", c.calls)
				}
				m := e.ledgerRun(p, c, t0.Add(2*time.Minute))
				if c.calls != 2 {
					t.Errorf("checks = %d, want 2: the new result has its own wait", c.calls)
				}
				if got := len(m.tenantPassed) == 1; got != passedBefore {
					t.Errorf("pages in use = %v, want %v", got, passedBefore)
				}
			})
		}
		t.Run(path+", same pod inputs", func(t *testing.T) {
			e, p, c := setup(t)
			e.ledgerRun(p, c, t0.Add(time.Minute))
			if c.calls != 1 {
				t.Errorf("checks = %d, want 1: the wait was cut short", c.calls)
			}
		})
		t.Run(path+", no recorded pod hash", func(t *testing.T) {
			e, p, c := setup(t)
			l := e.ledger(p)
			entry := l[e.ns+"/tenant"]
			entry.NotRunPod = ""
			l[e.ns+"/tenant"] = entry
			if err := writeTenantLedger(e.ctx, e.k8s, p, l); err != nil {
				t.Fatal(err)
			}
			e.edit(p, changes["node selector"])
			e.ledgerRun(p, c, t0.Add(time.Minute))
			if c.calls != 1 {
				t.Errorf("checks = %d, want 1: an entry without a hash keeps its wait", c.calls)
			}
		})
	}
}

func TestTenantStep_AVerdictIsNotCheckedAgainForPodInputs(t *testing.T) {
	t0 := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for _, state := range []checkState{checkPassed, checkFailed} {
		e := newProxyEnv(t)
		p, _ := e.tenantProxy(synapsev1alpha1.ConfigCheckRequired)
		e.tenantCM("tenant", page("<p>one</p>"))
		c := &countingChecker{state: state}
		e.ledgerRun(p, c, t0)
		e.edit(p, func(s *synapsev1alpha1.SynapseProxySpec) { s.NodeSelector = map[string]string{"pool": "edge"} })
		e.ledgerRun(p, c, t0.Add(time.Minute))
		if c.calls != 1 {
			t.Errorf("state %v: checks = %d, want 1", state, c.calls)
		}
	}
}
