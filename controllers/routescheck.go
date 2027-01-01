package controllers

import (
	"context"
	"crypto/sha256"
	"fmt"
	"maps"
	"sort"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// routesCandidate is what a render is about to write to the routes
// ConfigMap.
type routesCandidate struct {
	// Upstreams is the routes file.
	Upstreams string
	// Files are the CA bundles and response pages that go with it.
	Files map[string]string
	// Sticky says a route turns sticky sessions on.
	Sticky bool
	// CertNames are the sorted file names of the proxy's certificates
	// Secret. The check pod gets them as empty files; the routes ConfigMap
	// never holds them.
	CertNames []string
	// Sources say which objects the parts of Upstreams came from. They are
	// read only to tell the objects of a refused change; hash and data
	// never read them.
	Sources routeSources
}

// certStubPrefix starts the companion keys that stand for certificate files.
// The key carries the position, not the name, so a long name cannot make an
// invalid key; the name is the file name the key is mounted as.
const certStubPrefix = "certstub."

func certStubKey(i int) string { return fmt.Sprintf("%s%04d", certStubPrefix, i) }

// checkData is what the check's companion holds: the candidate and an empty
// stub for each certificate file.
func (c routesCandidate) checkData() map[string]string {
	d := c.data()
	for i := range c.CertNames {
		d[certStubKey(i)] = ""
	}
	return d
}

func (c routesCandidate) data() map[string]string {
	d := map[string]string{UpstreamsKey: c.Upstreams}
	maps.Copy(d, c.Files)
	return d
}

// hash is what a verdict on the candidate is valid for, besides the image.
func (c routesCandidate) hash() string {
	d := c.data()
	names := make([]string, 0, len(d))
	for n := range d {
		names = append(names, n)
	}
	sort.Strings(names)
	h := sha256.New()
	for _, n := range names {
		fmt.Fprintf(h, "%d:%s\n%d:%s\n", len(n), n, len(d[n]), d[n])
	}
	if len(c.CertNames) > 0 {
		fmt.Fprintf(h, "certs\n")
		for _, n := range c.CertNames {
			fmt.Fprintf(h, "%d:%s\n", len(n), n)
		}
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

// operatorWrites says the key is one the routes render writes to the
// routes ConfigMap, as opposed to one somebody else keeps there.
func operatorWrites(key string) bool {
	return key == UpstreamsKey || caFileRE.MatchString(key) || strings.HasPrefix(key, pageKeyPrefix)
}

// sameRoutes says the ConfigMap already holds the candidate.
func sameRoutes(live, want map[string]string) bool {
	for k, v := range live {
		if w, ok := want[k]; operatorWrites(k) && (!ok || w != v) {
			return false
		}
	}
	for k, v := range want {
		if l, ok := live[k]; !ok || l != v {
			return false
		}
	}
	return true
}

// routesCheckInput is what checks a candidate routes file: the proxy's
// running configuration with the candidate as its routes file.
func routesCheckInput(p *synapsev1alpha1.SynapseProxy, secretName, apiKey string, policy synapsev1alpha1.ConfigCheckPolicy, c routesCandidate) checkInput {
	in := proxyCheckInput(p, secretName, "", apiKey, policy, nil)
	in.Part = proxyPartRoutesCheck
	// The mounted config Secret is named after its content, so a change to
	// the proxy's configuration is a new key.
	_, _, _, mountsSuffix := proxyCheckMounts(&p.Spec)
	in.ConfigHash = c.hash() + ":" + secretName + mountsSuffix
	in.RetryNotRun = true
	data := c.checkData()
	in.Companion = func(m metav1.ObjectMeta) client.Object {
		return &corev1.ConfigMap{ObjectMeta: m, Data: maps.Clone(data)}
	}
	if len(c.CertNames) > 0 {
		items := make([]corev1.KeyToPath, len(c.CertNames))
		for i, n := range c.CertNames {
			items[i] = corev1.KeyToPath{Key: certStubKey(i), Path: n}
		}
		in.CompanionViews = append(in.CompanionViews, companionView{Volume: "cert-names", MountPath: proxyCertsDir, Items: items})
	}
	if c.Sticky {
		in.Volumes = append(in.Volumes, corev1.Volume{Name: "sticky-key", VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{SecretName: proxyStickyKeyName(p)},
		}})
		in.Mounts = append(in.Mounts, corev1.VolumeMount{Name: "sticky-key", MountPath: proxyStickyDir, ReadOnly: true})
	}
	return in
}

// certNames are the sorted file names of a certificates Secret.
func certNames(s *corev1.Secret) []string {
	names := make([]string, 0, len(s.Data))
	for n := range s.Data {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// routesGate holds a routes file back until Synapse accepts it. It is one
// render's: the outcome is what that render left to record.
type routesGate struct {
	client   client.Client
	checker  Checker
	recorder record.EventRecorder
	proxy    *synapsev1alpha1.SynapseProxy
	policy   synapsev1alpha1.ConfigCheckPolicy

	// Held says the candidate was not written.
	Held bool
	// Requeue is when to look at a held candidate again.
	Requeue time.Duration
	// Blamed are the objects that brought what a fresh refusal of a held
	// candidate is about, when that can be told. They are warned once the
	// verdict is recorded.
	Blamed []blamedObject
	// Record says status.routesCheck is to become Status, which is nil to
	// clear it. Without it the status stays as it is.
	Record bool
	Status *synapsev1alpha1.RoutesCheckStatus
	// Unchanged says the candidate is what the ConfigMap already holds.
	Unchanged bool
}

func (g *routesGate) warn(reason, format string, args ...any) {
	if g.recorder != nil {
		g.recorder.Eventf(g.proxy, corev1.EventTypeWarning, reason, format, args...)
	}
}

// unchecked lets the candidate through: there is no configuration of the
// proxy to check it with, and the proxy waits for its routes.
func (g *routesGate) unchecked(why string) (bool, error) {
	g.warn("RoutesNotChecked", "the routes were applied without a check: %s", why)
	g.Record = true
	return false, nil
}

// hold keeps the candidate back for a reason that is no verdict on it, and
// says so once.
func (g *routesGate) hold(hash, reason, message string, requeue time.Duration, warn bool) (bool, error) {
	if prior := g.proxy.Status.RoutesCheck; prior != nil && prior.Result == synapsev1alpha1.ConfigCheckFailed && prior.Hash == hash {
		// The refusal of this very candidate still stands, and is what the
		// status says; a hold must not make it checked again.
		g.Held, g.Requeue = true, requeue
		return true, nil
	}
	if prior := g.proxy.Status.RoutesCheck; prior != nil && refusesLiveRoutes(prior) {
		// The routes in use stay refused until they are checked again; a
		// candidate that waits must not take that away.
		g.Held, g.Requeue = true, requeue
		return true, nil
	}
	rc := &synapsev1alpha1.RoutesCheckStatus{Hash: hash, Reason: reason, Message: message}
	if prior := g.proxy.Status.RoutesCheck; warn && (prior == nil || prior.Result != "" || prior.Hash != hash || prior.Reason != reason || prior.Message != message) {
		g.warn(reason, "the routes were held back: %s", message)
	}
	g.Record, g.Status = true, rc
	g.Held, g.Requeue = true, requeue
	return true, nil
}

// configSecretName is the Secret the Deployment mounts as the proxy's
// configuration.
func configSecretName(d *appsv1.Deployment) string {
	for _, v := range d.Spec.Template.Spec.Volumes {
		if v.Name == "config" && v.Secret != nil {
			return v.Secret.SecretName
		}
	}
	return ""
}

// cannotCheck is what a candidate gets that the check has nothing to run on:
// under Required it waits, otherwise it goes out unchecked.
func (g *routesGate) cannotCheck(hash, why string) (bool, error) {
	if g.policy == synapsev1alpha1.ConfigCheckRequired {
		return g.hold(hash, ReasonCheckConfigNotRun, "the configuration could not be checked, and policy Required holds it: "+why, checkPendingRetry, true)
	}
	return g.unchecked(why)
}

// refusesLiveRoutes says the verdict is a refusal of the routes in use, as
// opposed to one of a candidate that was held.
func refusesLiveRoutes(rc *synapsev1alpha1.RoutesCheckStatus) bool {
	return rc.Result == synapsev1alpha1.ConfigCheckFailed && rc.Reason == ReasonRoutesInUseRefused
}

// Check says whether the candidate is held back.
func (g *routesGate) Check(ctx context.Context, c routesCandidate) (bool, error) {
	p := g.proxy
	var live corev1.ConfigMap
	noRoutes := false
	switch err := g.client.Get(ctx, proxyUpstreamsName(p), &live); {
	case apierrors.IsNotFound(err):
		noRoutes = true
	case err != nil:
		return false, err
	}
	var deploy appsv1.Deployment
	deployErr := g.client.Get(ctx, client.ObjectKeyFromObject(p), &deploy)
	noDeploy := apierrors.IsNotFound(deployErr)
	if deployErr != nil && !noDeploy {
		return false, deployErr
	}
	// Only the very first routes, with no proxy to run them, go out
	// unchecked whatever the policy: the proxy waits for them.
	if noRoutes && noDeploy {
		return g.unchecked("there are no routes yet and the proxy has no configuration yet")
	}
	secretName := configSecretName(&deploy)
	// Only the names of the certificates go to the check, never their data.
	// The render has just written the Secret, and a cached read may not have
	// seen that yet, so its names are the ones to use. Without them (the
	// certificates are not projected into a Secret) the Secret is read.
	certsMissing := false
	if len(c.CertNames) == 0 {
		var certs corev1.Secret
		switch err := g.client.Get(ctx, proxyCertsName(p), &certs); {
		case apierrors.IsNotFound(err):
			certsMissing = true
		case err != nil:
			return false, err
		}
		c.CertNames = certNames(&certs)
	}

	// Routes that are already live are never held. A verdict about them
	// stays whatever the check against the current inputs says, until a
	// check of those inputs has returned.
	same := !noRoutes && sameRoutes(live.Data, c.data())
	rc := p.Status.RoutesCheck
	if same {
		g.Unchanged = true
		verdict := rc != nil && rc.Result != ""
		// Without a Deployment there is nothing to check against, so the
		// verdict stays as it is.
		if verdict && (noDeploy || rc.Hash == routesCheckInput(p, secretName, "", g.policy, c).Key()) {
			// A verdict stays while it is about the routes now live.
			g.Record, g.Status = true, rc.DeepCopy()
			return false, nil
		}
		// A pass or a refusal stays until a check of the current inputs
		// returns, whatever it was about: a refusal of a held candidate may
		// have taken the place of a refusal of these routes. Only a result
		// that gave no verdict goes unchecked.
		if !verdict || rc.Result == synapsev1alpha1.ConfigCheckNotRun {
			g.Record = true
			return false, nil
		}
	}
	if noDeploy {
		return g.cannotCheck(routesCheckInput(p, "", "", g.policy, c).Key(), "the proxy has no Deployment to check the routes against")
	}

	// What the check mounts must be there. Under IfPossible the routes go
	// out without a check; under Required they wait for it.
	if certsMissing {
		if same {
			return false, nil
		}
		return g.cannotCheck(routesCheckInput(p, secretName, "", g.policy, c).Key(), "the certificates Secret does not exist yet")
	}
	mounted := []string{secretName}
	if c.Sticky {
		mounted = append(mounted, proxyStickyKeyName(p))
	}
	var redact []string
	for _, name := range mounted {
		var s corev1.Secret
		err := g.client.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: name}, &s)
		if name == "" || apierrors.IsNotFound(err) {
			if same {
				return false, nil
			}
			return g.cannotCheck(routesCheckInput(p, secretName, "", g.policy, c).Key(), "the Secret the check mounts does not exist yet")
		}
		if err != nil {
			return false, err
		}
		if name == secretName {
			redact = append(redact, proxyConfigRedactions(s.Data[proxyConfigKey])...)
		}
		if name == proxyStickyKeyName(p) {
			if k := s.Data[proxyStickyKey]; len(k) > 0 {
				redact = append(redact, string(k))
			}
		}
	}

	// Without the API key the check still runs: it is only redacted.
	var ref *synapsev1alpha1.SecretKeyReference
	if p.Spec.Platform != nil {
		ref = p.Spec.Platform.APIKeySecretRef
	}
	apiKey, _, msg, err := resolveAPIKey(ctx, g.client, p.Namespace, ref)
	if err != nil {
		return false, err
	}
	if msg != "" {
		apiKey = ""
	}
	var (
		prior *synapsev1alpha1.ConfigCheckStatus
		valid *metav1.Condition
	)
	if rc := p.Status.RoutesCheck; rc != nil && rc.Result != "" {
		prior = &synapsev1alpha1.ConfigCheckStatus{Hash: rc.Hash, Result: rc.Result}
		valid = &metav1.Condition{Reason: ReasonCheckConfigFailed, Message: rc.Message}
	}
	in := routesCheckInput(p, secretName, apiKey, g.policy, c)
	in.Redact = redact
	d, err := decideCheck(ctx, g.checker, in, prior, valid)
	if err != nil {
		return false, err
	}
	// A check of routes that are live only replaces the verdict on a result.
	if d.Record && d.Status != nil && !(same && d.Status.Result == synapsev1alpha1.ConfigCheckNotRun) {
		g.Record = true
		g.Status = &synapsev1alpha1.RoutesCheckStatus{Hash: d.Status.Hash, Result: d.Status.Result}
		switch d.Status.Result {
		case synapsev1alpha1.ConfigCheckFailed:
			g.Status.Message = d.Message
			if same {
				g.Status.Reason = ReasonRoutesInUseRefused
				g.warn(ReasonCheckConfigFailed, "the routes in use were refused against the current certificates and configuration: %s", d.Message)
			} else {
				g.warn(ReasonCheckConfigFailed, "the routes were held back: %s", d.Message)
				g.Blamed = blameRefusal(live.Data[UpstreamsKey], c)
			}
		case synapsev1alpha1.ConfigCheckNotRun:
			g.Status.Message = d.Event
		}
	}
	if d.Event != "" {
		g.warn(ReasonCheckConfigNotRun, "%s", d.Event)
	}
	if same {
		// Nothing is held: the routes are in use. A pending check is looked
		// at again.
		g.Requeue = d.Requeue
		return false, nil
	}
	if d.Held {
		if !d.Record && !d.Invalid && d.Reason != "" {
			return g.hold(in.Key(), d.Reason, d.Message, d.Requeue, d.Reason != ReasonCheckPending)
		}
		g.Held, g.Requeue = true, d.Requeue
	}
	return d.Held, nil
}

// routesCheckValid is the RoutesValid condition for a verdict, or nil when
// there is none to report.
func routesCheckValid(spec *synapsev1alpha1.ConfigCheckSpec, rc *synapsev1alpha1.RoutesCheckStatus) *metav1.Condition {
	if spec == nil || !spec.Routes || rc == nil {
		return nil
	}
	c := &metav1.Condition{Type: ConditionRoutesValid}
	switch rc.Result {
	case synapsev1alpha1.ConfigCheckPassed:
		c.Status, c.Reason, c.Message = metav1.ConditionTrue, ReasonRoutesChecked, "Synapse accepted the routes"
	case synapsev1alpha1.ConfigCheckFailed:
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, ReasonCheckConfigFailed, rc.Message
	default:
		c.Status, c.Reason, c.Message = metav1.ConditionUnknown, ReasonCheckConfigNotRun, rc.Message
		if rc.Result == "" && rc.Reason != "" {
			c.Reason = rc.Reason
		}
	}
	return c
}
