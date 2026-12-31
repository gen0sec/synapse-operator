package controllers

import (
	"context"
	"crypto/rand"
	"fmt"
	"net/netip"
	"path"
	"reflect"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// Conditions of a SynapseProxy and the reasons they carry.
const (
	// ConditionConfigValid says whether spec renders to a config.yaml.
	ConditionConfigValid = "ConfigValid"
	// ConditionAvailable mirrors the Deployment's own Available condition.
	ConditionAvailable = "Available"
	// ConditionReady is the summary: the spec as written is what runs.
	ConditionReady = "Ready"
	// ConditionRoutesValid says whether Synapse accepted the latest routes
	// the proxy was given, for a proxy that sets spec.configCheck.routes.
	ConditionRoutesValid = "RoutesValid"
	// ConditionProxyProtocolTrusted is present, and False, while the PROXY
	// protocol is on and the peers it trusts are missing or every peer.
	ConditionProxyProtocolTrusted = "ProxyProtocolTrusted"
	ReasonNoTrustedSources        = "NoTrustedSources"
	ReasonTrustsEveryPeer         = "TrustsEveryPeer"

	ReasonRendered          = "Rendered"
	ReasonInvalidConfig     = "InvalidConfig"
	ReasonSecretNotFound    = "SecretNotFound"
	ReasonSecretKeyNotFound = "SecretKeyNotFound"

	ReasonApplied                  = "Applied"
	ReasonConfigInvalid            = "ConfigInvalid"
	ReasonWaitingForRoutes         = "WaitingForRoutes"
	ReasonNameCollision            = "NameCollision"
	ReasonStickyKeyUnusable        = "StickyKeyUnusable"
	ReasonRollingOut               = "RollingOut"
	ReasonProgressDeadlineExceeded = "ProgressDeadlineExceeded"

	// What the configuration check says about the config. Not run is
	// reported as an event and, under policy Required, as a condition.
	ReasonCheckConfigFailed   = "CheckConfigFailed"
	ReasonCheckPending        = "CheckPending"
	ReasonCheckConfigNotRun   = "CheckConfigNotRun"
	ReasonCheckImageNotPulled = "CheckImageNotPulled"
	ReasonRoutesChecked       = "RoutesChecked"
	// ReasonRoutesInUseRefused marks a refusal in status.routesCheck as one of
	// the routes that are live, not of a candidate that was held.
	ReasonRoutesInUseRefused = "RoutesInUseRefused"
	// ReasonRoutesChangeRefused is the Warning on an Ingress or HTTPRoute
	// whose change Synapse refused.
	ReasonRoutesChangeRefused = "RoutesChangeRefused"
)

// proxyFieldOwner is the field manager the proxy's objects are applied as.
const proxyFieldOwner = "synapse-operator"

// proxyAPIKeySecretIndex indexes SynapseProxies by the Secret their API key
// comes from, so a change to that Secret finds the proxies that read it.
const proxyAPIKeySecretIndex = "spec.platform.apiKeySecretRef.name"

// proxyOTLPSecretIndex is the same for the Secrets of the OTLP headers.
const proxyOTLPSecretIndex = "spec.telemetry.otlp.headers.valueFrom.secretKeyRef.name"

// proxyCaptchaSecretIndex is the same for the Secrets of the captcha keys.
const proxyCaptchaSecretIndex = "spec.captcha.secretRefs.name"

// proxySnippetConfigMapIndex is the same for the ConfigMaps of spec.snippet.
const proxySnippetConfigMapIndex = "spec.snippet.configMapRef.name"

// proxyResponsePagesConfigMapIndex finds the proxies that read a ConfigMap as
// their response pages.
const proxyResponsePagesConfigMapIndex = "spec.responsePages.configMapRef.name"

// collisionRetry is how often an object that is in the way is looked at
// again. Nothing watches objects the proxy does not own.
const collisionRetry = time.Minute

// SynapseProxyReconciler runs a SynapseProxy: it renders the config into a
// Secret and applies the ServiceAccount, Service and Deployment around it.
// The routes and certificates the pods also mount are written by
// SynapseRouteReconciler; this controller only waits for them.
//
// Every object is applied server-side as one field manager, so fields other
// writers set (an autoscaler, `kubectl rollout restart`) are left alone and
// fields this controller stops setting are removed.
//
// The pods are rolled by the config Secret's name, which is its content hash:
// this controller is the only thing that restarts them, and it has to cover
// everything they read at start.
//
// What it needs to be allowed is in config/proxy-controller/rbac.yaml, with
// SynapseRouteReconciler's. A change here that asks the API server for
// something new has to add it there, and one that stops asking has to take
// it out: the role's tests fail on both.
type SynapseProxyReconciler struct {
	client.Client
	// Recorder emits Events on the SynapseProxy. May be nil.
	Recorder record.EventRecorder
	// RuleReader reads the ConfigMaps of spec.snippet. They are the user's
	// and not the proxy's, so they are read live and not cached whole. Nil
	// means Client.
	RuleReader client.Reader
	// Checker has Synapse check a configuration before it is applied. Nil
	// means no check.
	Checker Checker
	// NoJobs leaves Jobs unwatched.
	NoJobs bool
}

// proxyOutcome is what one reconcile concluded, to be written to status.
type proxyOutcome struct {
	configValid metav1.Condition
	ready       metav1.Condition
	configHash  string
	// recordProxyProtocol says that proxyProtocol, which may be nil, replaces
	// the ProxyProtocolTrusted condition. A render that failed leaves it.
	recordProxyProtocol bool
	proxyProtocol       *metav1.Condition
	requeue             time.Duration
	// recordCheck says that configCheck, which may be nil, replaces
	// status.configCheck.
	recordCheck bool
	configCheck *synapsev1alpha1.ConfigCheckStatus
}

func (o *proxyOutcome) invalid(reason, message string) {
	o.configValid = metav1.Condition{Type: ConditionConfigValid, Status: metav1.ConditionFalse, Reason: reason, Message: message}
	o.notReady(ReasonConfigInvalid, message)
}

func (o *proxyOutcome) notReady(reason, message string) {
	o.ready = metav1.Condition{Type: ConditionReady, Status: metav1.ConditionFalse, Reason: reason, Message: message}
}

func (r *SynapseProxyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var proxy synapsev1alpha1.SynapseProxy
	if err := r.Get(ctx, req.NamespacedName, &proxy); err != nil {
		if apierrors.IsNotFound(err) {
			mProxyReady.DeleteLabelValues(req.Namespace, req.Name)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	if !proxy.DeletionTimestamp.IsZero() {
		// Everything the proxy owns goes with it.
		return ctrl.Result{}, nil
	}

	outcome, err := r.reconcile(ctx, &proxy)
	if err != nil {
		return ctrl.Result{}, err
	}
	if err := r.writeStatus(ctx, &proxy, outcome); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: outcome.requeue}, nil
}

// reconcile brings the proxy's objects in line with its spec, as far as it
// can. A returned error is one worth retrying; anything the user has to fix
// is reported through the outcome instead, with the running objects left as
// they are.
func (r *SynapseProxyReconciler) reconcile(ctx context.Context, proxy *synapsev1alpha1.SynapseProxy) (*proxyOutcome, error) {
	o := &proxyOutcome{}

	if message := validateProxyVolumes(&proxy.Spec); message != "" {
		o.invalid(ReasonInvalidVolumes, message)
		return o, nil
	}

	apiKey, reason, message, err := r.apiKey(ctx, proxy)
	if err != nil {
		return nil, err
	}
	if reason != "" {
		o.invalid(reason, message)
		return o, nil
	}

	headerSecrets, reason, message, err := resolveOTLPHeaders(ctx, r.Client, proxy.Namespace, proxyOTLPSpec(&proxy.Spec))
	if err != nil {
		return nil, err
	}
	if reason != "" {
		o.invalid(reason, message)
		return o, nil
	}

	captchaSecrets, reason, message, err := resolveProxyCaptcha(ctx, r.Client, proxy.Namespace, proxy.Spec.Captcha)
	if err != nil {
		return nil, err
	}
	if reason != "" {
		o.invalid(reason, message)
		return o, nil
	}

	access, flow, reason, message, err := resolveProxySnippetFiles(ctx, r.ruleReader(), proxy)
	if err != nil {
		return nil, err
	}
	if reason != "" {
		o.invalid(reason, message)
		return o, nil
	}

	pages, reason, message, err := resolveResponsePages(ctx, r.ruleReader(), proxy)
	if err != nil {
		return nil, err
	}
	if reason != "" {
		o.invalid(reason, message)
		return o, nil
	}

	cfg, errs := RenderProxyConfig(ProxyConfigInput{Proxy: proxy, APIKey: apiKey, OTLPSecrets: headerSecrets,
		CaptchaSecrets: captchaSecrets, AccessSnippetFiles: agentRuleFileNames(access), FlowSnippetFiles: agentRuleFileNames(flow)})
	if len(errs) > 0 {
		o.invalid(ReasonInvalidConfig, errs.ToAggregate().Error())
		return o, nil
	}
	snippets := append(slices.Clone(access), flow...)
	if len(snippets) > 0 {
		if reason, message := checkProxySecretSize(cfg.YAML, snippets); reason != "" {
			o.invalid(reason, message)
			return o, nil
		}
	}
	o.configValid = metav1.Condition{Type: ConditionConfigValid, Status: metav1.ConditionTrue, Reason: ReasonRendered,
		Message: "spec renders to a Synapse configuration"}
	o.configHash = cfg.Hash
	o.recordProxyProtocol = true
	o.proxyProtocol = proxyProtocolTrust(proxy.Spec.ProxyProtocol)

	// Before the routes are looked at: the routes file names the key's path,
	// and the pods mount the key from their first start.
	if reason, message, err := r.ensureStickyKey(ctx, proxy); err != nil {
		return nil, err
	} else if reason != "" {
		o.notReady(reason, message)
		o.requeue = collisionRetry
		return o, nil
	}

	// The pods mount the routes and the certificates, and Synapse does not
	// start watching a routes file that was missing when it started.
	if missing, err := r.missingRouteOutput(ctx, proxy); err != nil {
		return nil, err
	} else if missing != "" {
		o.notReady(ReasonWaitingForRoutes, missing)
		return o, nil
	}

	secret := buildProxyConfigSecret(proxy, cfg, snippets...)
	objects := []client.Object{
		secret,
		buildProxyServiceAccount(proxy),
		buildProxyService(proxy),
		buildProxyDeployment(proxy, secret.Name),
	}
	toCheck := objects
	if pages != nil {
		name := proxyResponsePagesName(proxy)
		toCheck = append(slices.Clone(objects), &corev1.ConfigMap{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
			ObjectMeta: metav1.ObjectMeta{Namespace: name.Namespace, Name: name.Name},
		})
	}
	// All of them, before any is written: half a proxy is worse than none.
	for _, obj := range toCheck {
		if inTheWay, err := r.inTheWay(ctx, proxy, obj); err != nil {
			return nil, err
		} else if inTheWay != "" {
			o.notReady(ReasonNameCollision, inTheWay)
			o.requeue = collisionRetry
			return o, nil
		}
	}
	// The check reads the candidate config from its Secret, so that goes
	// first. The Deployment is only touched once the check lets it through.
	if err := r.apply(ctx, secret); err != nil {
		return nil, fmt.Errorf("apply %T %s: %w", secret, secret.GetName(), err)
	}
	held, checked, err := r.checkConfig(ctx, proxy, o, cfg, secret.Name, apiKey, pages)
	if err != nil {
		return nil, err
	}
	if held {
		return o, nil
	}
	// Taking the pages away needs no check and no rollout.
	if pages == nil {
		if collided, err := r.acceptOrCollide(ctx, proxy, o, nil); err != nil {
			return nil, err
		} else if collided {
			return o, nil
		}
	}
	mayRunOtherImage := false
	if pages != nil && checked {
		var err error
		if mayRunOtherImage, err = r.mayRunOtherImage(ctx, proxy, objects[3].(*appsv1.Deployment)); err != nil {
			return nil, err
		}
	}
	var appliedGeneration int64
	for _, obj := range objects[1:] {
		applied, err := applyObject(ctx, r.Client, proxyFieldOwner, obj)
		if err != nil {
			return nil, fmt.Errorf("apply %T %s: %w", obj, obj.GetName(), err)
		}
		if _, ok := obj.(*appsv1.Deployment); ok {
			appliedGeneration = applied.GetGeneration()
		}
	}
	if err := r.pruneConfigSecrets(ctx, proxy, secret.Name); err != nil {
		return nil, err
	}

	var deploy appsv1.Deployment
	if err := r.Get(ctx, client.ObjectKeyFromObject(proxy), &deploy); err != nil {
		return nil, err
	}
	reason, message = rolloutState(&deploy)
	// A set is accepted only for the content the check passed. An older
	// Synapse refuses a routes file that has response_pages, so while pods
	// may still run another image than the one that checked it, the set
	// waits for the rollout. The cache may still show the roll before this
	// apply, which is why its generation must reach the applied one.
	if pages != nil && checked {
		if mayRunOtherImage && (deploy.Generation < appliedGeneration || reason != ReasonApplied) {
			if o.requeue == 0 || o.requeue > checkNotRunRetry {
				o.requeue = checkNotRunRetry
			}
		} else if collided, err := r.acceptOrCollide(ctx, proxy, o, pages); err != nil {
			return nil, err
		} else if collided {
			return o, nil
		}
	}
	if deploy.Generation < appliedGeneration && reason == ReasonApplied {
		reason, message = ReasonRollingOut, "waiting for the Deployment to be observed"
	}
	if reason == ReasonApplied {
		o.ready = metav1.Condition{Type: ConditionReady, Status: metav1.ConditionTrue, Reason: reason, Message: message}
	} else {
		o.notReady(reason, message)
	}
	return o, nil
}

// ensureStickyKey makes sure the Secret with the signing key of sticky
// sessions exists and holds a key Synapse takes. A non-empty reason means it
// cannot be used as it is and says why.
//
//   - Absent: it is created with a fresh key.
//   - The proxy's own, with a key that is too short: the key is replaced, as
//     nothing else can have put it there.
//   - Nobody's: it is adopted, so that a key can be shared between proxies or
//     kept by whoever manages secrets. Its data is never written; if it is too
//     short, that is reported.
//   - Another object's: it is in the way.
func (r *SynapseProxyReconciler) ensureStickyKey(ctx context.Context, proxy *synapsev1alpha1.SynapseProxy) (reason, message string, err error) {
	name := client.ObjectKey{Namespace: proxy.Namespace, Name: proxyStickyKeyName(proxy)}
	var existing corev1.Secret
	if err := r.Get(ctx, name, &existing); apierrors.IsNotFound(err) {
		key, err := newStickyKey()
		if err != nil {
			return "", "", err
		}
		err = r.Create(ctx, buildProxyStickyKeySecret(proxy, key))
		if err == nil {
			return "", "", nil
		}
		// Another reconcile was first: read what it wrote.
		if !apierrors.IsAlreadyExists(err) {
			return "", "", err
		}
		if err := r.Get(ctx, name, &existing); err != nil {
			return "", "", err
		}
	} else if err != nil {
		return "", "", err
	}

	switch owner := metav1.GetControllerOf(&existing); {
	case owner != nil && !metav1.IsControlledBy(&existing, proxy):
		return ReasonNameCollision, fmt.Sprintf("Secret %q already exists and does not belong to this SynapseProxy", name.Name), nil
	case owner != nil && len(existing.Data[proxyStickyKey]) < proxyStickyKeyLen:
		key, err := newStickyKey()
		if err != nil {
			return "", "", err
		}
		existing.Data = map[string][]byte{proxyStickyKey: key}
		if err := r.Update(ctx, &existing); err != nil {
			return "", "", err
		}
		if r.Recorder != nil {
			r.Recorder.Eventf(proxy, corev1.EventTypeNormal, "StickyKeyReplaced",
				"Secret %q held fewer than %d bytes under %q; it has a new key", name.Name, proxyStickyKeyLen, proxyStickyKey)
		}
	case owner == nil && len(existing.Data[proxyStickyKey]) < proxyStickyKeyLen:
		return ReasonStickyKeyUnusable, fmt.Sprintf(
			"Secret %q holds %d bytes under %q and Synapse needs at least %d; it is not ours to change, so fix it or delete it",
			name.Name, len(existing.Data[proxyStickyKey]), proxyStickyKey, proxyStickyKeyLen), nil
	}
	return "", "", nil
}

// newStickyKey returns a random key of the length Synapse requires.
func newStickyKey() ([]byte, error) {
	key := make([]byte, proxyStickyKeyLen)
	if _, err := rand.Read(key); err != nil {
		return nil, fmt.Errorf("generate the sticky sessions key: %w", err)
	}
	return key, nil
}

// apiKey resolves spec.platform.apiKeySecretRef. A non-empty reason means the
// reference cannot be resolved and says why.
func (r *SynapseProxyReconciler) apiKey(ctx context.Context, proxy *synapsev1alpha1.SynapseProxy) (key, reason, message string, err error) {
	if proxy.Spec.Platform == nil {
		return "", "", "", nil
	}
	return resolveAPIKey(ctx, r.Client, proxy.Namespace, proxy.Spec.Platform.APIKeySecretRef)
}

// resolveAPIKey reads the Secret key ref points at. No ref is no key. A
// non-empty reason means the reference cannot be resolved and says why.
func resolveAPIKey(ctx context.Context, c client.Reader, namespace string, ref *synapsev1alpha1.SecretKeyReference) (key, reason, message string, err error) {
	if ref == nil {
		return "", "", "", nil
	}
	return resolveSecretKey(ctx, c, namespace, ref, "spec.platform.apiKeySecretRef")
}

// resolveSecretKey reads the Secret key ref points at. A non-empty reason
// means it cannot be resolved; the message names the field at path.
func resolveSecretKey(ctx context.Context, c client.Reader, namespace string, ref *synapsev1alpha1.SecretKeyReference, path string) (value, reason, message string, err error) {
	var secret corev1.Secret
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: ref.Name}, &secret); err != nil {
		if apierrors.IsNotFound(err) {
			return "", ReasonSecretNotFound, fmt.Sprintf("%s: Secret %q not found", path, ref.Name), nil
		}
		return "", "", "", err
	}
	data, ok := secret.Data[ref.Key]
	if !ok || len(data) == 0 {
		return "", ReasonSecretKeyNotFound, fmt.Sprintf("%s: Secret %q has no key %q", path, ref.Name, ref.Key), nil
	}
	return string(data), "", "", nil
}

// missingRouteOutput names the first of the route controller's two objects
// that is not there yet, or returns "".
func (r *SynapseProxyReconciler) missingRouteOutput(ctx context.Context, proxy *synapsev1alpha1.SynapseProxy) (string, error) {
	var routes corev1.ConfigMap
	name := proxyUpstreamsName(proxy)
	if err := r.Get(ctx, name, &routes); err != nil && !apierrors.IsNotFound(err) {
		return "", err
	} else if err != nil || !metav1.IsControlledBy(&routes, proxy) || routes.Data[UpstreamsKey] == "" {
		return fmt.Sprintf("the routes ConfigMap %q has not been rendered yet", name.Name), nil
	}
	var certs corev1.Secret
	name = proxyCertsName(proxy)
	if err := r.Get(ctx, name, &certs); err != nil && !apierrors.IsNotFound(err) {
		return "", err
	} else if err != nil || !metav1.IsControlledBy(&certs, proxy) {
		return fmt.Sprintf("the certificates Secret %q has not been rendered yet", name.Name), nil
	}
	return "", nil
}

// inTheWay reports an object that already exists under obj's name without
// being this proxy's. It is left untouched: applying over it would take it
// from whoever it belongs to.
func (r *SynapseProxyReconciler) inTheWay(ctx context.Context, proxy *synapsev1alpha1.SynapseProxy, obj client.Object) (string, error) {
	return objectInTheWay(ctx, r.Client, proxy, "SynapseProxy", obj)
}

// objectInTheWay reports an object that already exists under obj's name
// without being controlled by owner, or returns "".
func objectInTheWay(ctx context.Context, c client.Reader, owner client.Object, ownerKind string, obj client.Object) (string, error) {
	existing := obj.DeepCopyObject().(client.Object)
	if err := c.Get(ctx, client.ObjectKeyFromObject(obj), existing); err != nil {
		return "", client.IgnoreNotFound(err)
	}
	if metav1.IsControlledBy(existing, owner) {
		return "", nil
	}
	kind := obj.GetObjectKind().GroupVersionKind().Kind
	return fmt.Sprintf("%s %q already exists and does not belong to this %s", kind, obj.GetName(), ownerKind), nil
}

// apply applies obj server-side.
func (r *SynapseProxyReconciler) apply(ctx context.Context, obj client.Object) error {
	_, err := applyObject(ctx, r.Client, proxyFieldOwner, obj)
	return err
}

// applyObject applies obj server-side as fieldOwner and returns the object as
// the API server stored it. The empty status the conversion writes out is
// ignored by the API server: status is a subresource of everything applied
// here that has one.
func applyObject(ctx context.Context, c client.Client, fieldOwner string, obj client.Object) (client.Object, error) {
	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		return nil, err
	}
	u := &unstructured.Unstructured{Object: content}
	if err := c.Patch(ctx, u, client.Apply, client.FieldOwner(fieldOwner), client.ForceOwnership); err != nil {
		return nil, err
	}
	return u, nil
}

// pruneConfigSecrets deletes the proxy's config Secrets that nothing mounts
// any more: every one but the current, and but those of ReplicaSets that
// still have pods, which are finishing a rollout.
func (r *SynapseProxyReconciler) pruneConfigSecrets(ctx context.Context, proxy *synapsev1alpha1.SynapseProxy, current string) error {
	inUse := map[string]bool{current: true}
	var replicaSets appsv1.ReplicaSetList
	if err := r.List(ctx, &replicaSets, client.InNamespace(proxy.Namespace), client.MatchingLabels(proxySelector(proxy))); err != nil {
		return err
	}
	for i := range replicaSets.Items {
		rs := &replicaSets.Items[i]
		if rs.Status.Replicas == 0 && (rs.Spec.Replicas == nil || *rs.Spec.Replicas == 0) {
			continue
		}
		for _, v := range rs.Spec.Template.Spec.Volumes {
			if v.Secret != nil {
				inUse[v.Secret.SecretName] = true
			}
		}
	}

	var secrets corev1.SecretList
	selector := client.MatchingLabels{proxyLabel: proxy.Name, proxyPartLabel: proxyPartConfig}
	if err := r.List(ctx, &secrets, client.InNamespace(proxy.Namespace), selector); err != nil {
		return err
	}
	for i := range secrets.Items {
		s := &secrets.Items[i]
		if inUse[s.Name] || !metav1.IsControlledBy(s, proxy) {
			continue
		}
		if err := r.Delete(ctx, s); client.IgnoreNotFound(err) != nil {
			return err
		}
	}
	return nil
}

// rolloutState says whether the Deployment runs what it was last told to,
// the way `kubectl rollout status` decides it.
func rolloutState(d *appsv1.Deployment) (reason, message string) {
	if d.Generation > d.Status.ObservedGeneration {
		return ReasonRollingOut, "waiting for the Deployment to be observed"
	}
	for _, c := range d.Status.Conditions {
		if c.Type == appsv1.DeploymentProgressing && c.Reason == "ProgressDeadlineExceeded" {
			return ReasonProgressDeadlineExceeded, "the rollout made no progress within its deadline: " + c.Message
		}
	}
	want := int32(1)
	if d.Spec.Replicas != nil {
		want = *d.Spec.Replicas
	}
	switch s := d.Status; {
	case s.UpdatedReplicas < want:
		return ReasonRollingOut, fmt.Sprintf("%d of %d pods run the current configuration and image", s.UpdatedReplicas, want)
	case s.Replicas > s.UpdatedReplicas:
		return ReasonRollingOut, fmt.Sprintf("%d old pods are still shutting down", s.Replicas-s.UpdatedReplicas)
	case s.AvailableReplicas < s.UpdatedReplicas:
		return ReasonRollingOut, fmt.Sprintf("%d of %d pods are available", s.AvailableReplicas, s.UpdatedReplicas)
	}
	return ReasonApplied, "the pods run the current configuration and image"
}

// writeStatus records the outcome and what the live objects show.
func (r *SynapseProxyReconciler) writeStatus(ctx context.Context, proxy *synapsev1alpha1.SynapseProxy, o *proxyOutcome) error {
	before := proxy.DeepCopy()
	status := &proxy.Status
	previousReady := meta.FindStatusCondition(status.Conditions, ConditionReady)
	previousReason := ""
	if previousReady != nil {
		previousReason = previousReady.Reason
	}

	status.ObservedGeneration = proxy.Generation
	status.Selector = labels.SelectorFromSet(proxySelector(proxy)).String()
	if o.configHash != "" {
		status.ConfigHash = o.configHash
	}
	if o.recordCheck {
		status.ConfigCheck = o.configCheck
	}
	for _, c := range []metav1.Condition{o.configValid, o.ready} {
		c.ObservedGeneration = proxy.Generation
		meta.SetStatusCondition(&status.Conditions, c)
	}
	var trustEvent, trustMessage string
	if o.recordProxyProtocol {
		previous := meta.FindStatusCondition(status.Conditions, ConditionProxyProtocolTrusted)
		if c := o.proxyProtocol; c != nil {
			// The event follows the transition into a state, which the
			// condition remembers across an operator upgrade.
			if previous == nil || previous.Status != c.Status || previous.Reason != c.Reason {
				trustEvent, trustMessage = "ProxyProtocolUntrusted", c.Message
				if c.Reason == ReasonTrustsEveryPeer {
					trustEvent = "ProxyProtocolTrustsAll"
				}
			}
			c.ObservedGeneration = proxy.Generation
			meta.SetStatusCondition(&status.Conditions, *c)
		} else {
			meta.RemoveStatusCondition(&status.Conditions, ConditionProxyProtocolTrusted)
		}
	}
	if c := routesCheckValid(proxy.Spec.ConfigCheck, status.RoutesCheck); c != nil {
		c.ObservedGeneration = proxy.Generation
		meta.SetStatusCondition(&status.Conditions, *c)
	} else {
		meta.RemoveStatusCondition(&status.Conditions, ConditionRoutesValid)
	}

	// The running pods are reported whatever the outcome: an invalid spec
	// does not stop what is already there.
	var deploy appsv1.Deployment
	if err := r.Get(ctx, client.ObjectKeyFromObject(proxy), &deploy); err == nil && metav1.IsControlledBy(&deploy, proxy) {
		status.Replicas = deploy.Status.Replicas
		status.ReadyReplicas = deploy.Status.ReadyReplicas
		status.UpdatedReplicas = deploy.Status.UpdatedReplicas
		available := metav1.Condition{Type: ConditionAvailable, Status: metav1.ConditionFalse, Reason: "Unknown",
			Message: "the Deployment has not reported its availability", ObservedGeneration: proxy.Generation}
		for _, c := range deploy.Status.Conditions {
			if c.Type == appsv1.DeploymentAvailable {
				available.Status = metav1.ConditionStatus(c.Status)
				available.Reason, available.Message = c.Reason, c.Message
			}
		}
		meta.SetStatusCondition(&status.Conditions, available)
	} else if client.IgnoreNotFound(err) != nil {
		return err
	}
	var svc corev1.Service
	if err := r.Get(ctx, client.ObjectKeyFromObject(proxy), &svc); err == nil && metav1.IsControlledBy(&svc, proxy) {
		status.Addresses = serviceAddresses(&svc)
	} else if client.IgnoreNotFound(err) != nil {
		return err
	}

	ready := float64(0)
	if o.ready.Status == metav1.ConditionTrue {
		ready = 1
	}
	mProxyReady.WithLabelValues(proxy.Namespace, proxy.Name).Set(ready)

	if o.ready.Reason != previousReason && r.Recorder != nil {
		eventType := corev1.EventTypeNormal
		switch o.ready.Reason {
		case ReasonConfigInvalid, ReasonNameCollision, ReasonStickyKeyUnusable, ReasonProgressDeadlineExceeded,
			ReasonCheckConfigNotRun, ReasonCheckImageNotPulled:
			eventType = corev1.EventTypeWarning
		}
		r.Recorder.Event(proxy, eventType, o.ready.Reason, o.ready.Message)
	}

	// A patch with nothing in it changes nothing on the server.
	if err := r.Status().Patch(ctx, proxy, client.MergeFrom(before)); err != nil {
		return err
	}
	// After the write: the condition it saved is what stops a repeat.
	if trustEvent != "" && r.Recorder != nil {
		r.Recorder.Event(proxy, corev1.EventTypeWarning, trustEvent, trustMessage)
	}
	return nil
}

// serviceAddresses returns where the Service can be reached: its
// load-balancer addresses once it has any, its cluster IP until then.
func serviceAddresses(svc *corev1.Service) []string {
	var out []string
	for _, in := range svc.Status.LoadBalancer.Ingress {
		switch {
		case in.IP != "":
			out = append(out, in.IP)
		case in.Hostname != "":
			out = append(out, in.Hostname)
		}
	}
	if len(out) == 0 && svc.Spec.ClusterIP != "" && svc.Spec.ClusterIP != corev1.ClusterIPNone {
		out = append(out, svc.Spec.ClusterIP)
	}
	return out
}

// stickyKeyOwner maps a Secret named <proxy>-sticky-key to the SynapseProxy
// <proxy> of its namespace, when there is one. Owning the Secret does not
// report an adopted key, which has no owner reference. One the proxy owns is
// left to Owns.
func (r *SynapseProxyReconciler) stickyKeyOwner(ctx context.Context, secret client.Object) []reconcile.Request {
	proxyName, ok := strings.CutSuffix(secret.GetName(), proxyStickyKeySuffix)
	if !ok || proxyName == "" {
		return nil
	}
	var proxy synapsev1alpha1.SynapseProxy
	key := client.ObjectKey{Namespace: secret.GetNamespace(), Name: proxyName}
	if err := r.Get(ctx, key, &proxy); err != nil {
		if !apierrors.IsNotFound(err) {
			ctrl.LoggerFrom(ctx).Error(err, "get the SynapseProxy of a sticky key Secret")
		}
		return nil
	}
	if metav1.IsControlledBy(secret, &proxy) {
		return nil
	}
	return []reconcile.Request{{NamespacedName: key}}
}

func (r *SynapseProxyReconciler) ruleReader() client.Reader {
	if r.RuleReader != nil {
		return r.RuleReader
	}
	return r.Client
}

// SetupWithManager registers the controller.
func (r *SynapseProxyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.RuleReader == nil {
		r.RuleReader = mgr.GetAPIReader()
	}
	err := mgr.GetFieldIndexer().IndexField(context.Background(), &synapsev1alpha1.SynapseProxy{}, proxyAPIKeySecretIndex,
		func(obj client.Object) []string {
			p := obj.(*synapsev1alpha1.SynapseProxy)
			if p.Spec.Platform == nil || p.Spec.Platform.APIKeySecretRef == nil {
				return nil
			}
			return []string{p.Spec.Platform.APIKeySecretRef.Name}
		})
	if err != nil {
		return err
	}
	err = mgr.GetFieldIndexer().IndexField(context.Background(), &synapsev1alpha1.SynapseProxy{}, proxySnippetConfigMapIndex,
		func(obj client.Object) []string {
			sn := obj.(*synapsev1alpha1.SynapseProxy).Spec.Snippet
			if sn == nil {
				return nil
			}
			var names []string
			if sn.AccessByAxon != nil {
				names = append(names, sn.AccessByAxon.ConfigMapRef.Name)
			}
			if sn.FlowByAxon != nil && (sn.AccessByAxon == nil || sn.FlowByAxon.ConfigMapRef.Name != sn.AccessByAxon.ConfigMapRef.Name) {
				names = append(names, sn.FlowByAxon.ConfigMapRef.Name)
			}
			return names
		})
	if err != nil {
		return err
	}
	err = mgr.GetFieldIndexer().IndexField(context.Background(), &synapsev1alpha1.SynapseProxy{}, proxyResponsePagesConfigMapIndex,
		func(obj client.Object) []string {
			rp := obj.(*synapsev1alpha1.SynapseProxy).Spec.ResponsePages
			if rp == nil {
				return nil
			}
			return []string{rp.ConfigMapRef.Name}
		})
	if err != nil {
		return err
	}
	err = mgr.GetFieldIndexer().IndexField(context.Background(), &synapsev1alpha1.SynapseProxy{}, proxyOTLPSecretIndex,
		func(obj client.Object) []string {
			return otlpHeaderSecretNames(proxyOTLPSpec(&obj.(*synapsev1alpha1.SynapseProxy).Spec))
		})
	if err != nil {
		return err
	}
	err = mgr.GetFieldIndexer().IndexField(context.Background(), &synapsev1alpha1.SynapseProxy{}, proxyCaptchaSecretIndex,
		func(obj client.Object) []string {
			return proxyCaptchaSecretNames(obj.(*synapsev1alpha1.SynapseProxy).Spec.Captcha)
		})
	if err != nil {
		return err
	}
	// The Secrets of the API key, of the OTLP headers and of the captcha keys
	// are the user's, not the proxy's, so they are found through an index
	// rather than through ownership.
	readers := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, secret client.Object) []reconcile.Request {
		var reqs []reconcile.Request
		for _, index := range []string{proxyAPIKeySecretIndex, proxyOTLPSecretIndex, proxyCaptchaSecretIndex} {
			var proxies synapsev1alpha1.SynapseProxyList
			if err := r.List(ctx, &proxies, client.InNamespace(secret.GetNamespace()),
				client.MatchingFields{index: secret.GetName()}); err != nil {
				ctrl.LoggerFrom(ctx).Error(err, "list SynapseProxies reading a Secret")
				return nil
			}
			for i := range proxies.Items {
				reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&proxies.Items[i])})
			}
		}
		return reqs
	})

	// The same for the ConfigMaps of spec.snippet. Only their metadata is
	// watched: a changed ConfigMap has a new resourceVersion, and the files
	// are read live.
	snippetReaders := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, cm client.Object) []reconcile.Request {
		var proxies synapsev1alpha1.SynapseProxyList
		if err := r.List(ctx, &proxies, client.InNamespace(cm.GetNamespace()),
			client.MatchingFields{proxySnippetConfigMapIndex: cm.GetName()}); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "list SynapseProxies reading a ConfigMap")
			return nil
		}
		reqs := make([]reconcile.Request, 0, len(proxies.Items))
		for i := range proxies.Items {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&proxies.Items[i])})
		}
		return reqs
	})

	pageReaders := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, cm client.Object) []reconcile.Request {
		var proxies synapsev1alpha1.SynapseProxyList
		if err := r.List(ctx, &proxies, client.InNamespace(cm.GetNamespace()),
			client.MatchingFields{proxyResponsePagesConfigMapIndex: cm.GetName()}); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "list SynapseProxies reading response pages")
			return nil
		}
		reqs := make([]reconcile.Request, 0, len(proxies.Items))
		for i := range proxies.Items {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&proxies.Items[i])})
		}
		return reqs
	})

	b := ctrl.NewControllerManagedBy(mgr).
		// Named explicitly: the route controller is also `For` this kind.
		Named("synapse-proxy").
		// Only the spec: this controller's own status writes are not news.
		// The route controller's verdict on the routes is the exception: this
		// controller turns it into a condition.
		For(&synapsev1alpha1.SynapseProxy{}, builder.WithPredicates(predicate.Or(predicate.GenerationChangedPredicate{}, routesCheckChanged()))).
		Owns(&appsv1.Deployment{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.ServiceAccount{}).
		// The config Secrets, and the route controller's two outputs, whose
		// arrival is what a waiting proxy waits for.
		Owns(&corev1.Secret{}).
		Owns(&corev1.ConfigMap{}).
		Watches(&corev1.Secret{}, readers).
		Watches(&corev1.ConfigMap{}, snippetReaders, builder.OnlyMetadata).
		Watches(&corev1.ConfigMap{}, pageReaders, builder.OnlyMetadata).
		Watches(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(r.stickyKeyOwner))
	// A watch on Jobs the operator may not list stops the manager.
	if !r.NoJobs {
		b = b.Owns(&batchv1.Job{})
	}
	return b.Complete(r)
}

// checkConfig has Synapse check the candidate configuration. It reports
// whether the config is held back: the outcome then says why, and the
// running Deployment stays as it is. checked is true when the response pages
// of the candidate are cleared: they passed the check, or there is none to
// run because the policy is Off or the controller has no checker.
func (r *SynapseProxyReconciler) checkConfig(ctx context.Context, proxy *synapsev1alpha1.SynapseProxy, o *proxyOutcome, cfg ProxyConfigOutput, secretName, apiKey string, pages *responsePageSet) (held, checked bool, err error) {
	if r.Checker == nil {
		return false, true, nil
	}
	policy := checkPolicy(proxy.Spec.ConfigCheck)
	in := proxyCheckInput(proxy, secretName, cfg.Hash, apiKey, policy, pages)
	in.Redact = proxyConfigRedactions(cfg.YAML)
	in.HoldRefused = true
	if len(proxy.Spec.Volumes)+len(proxy.Spec.VolumeMounts) > 0 {
		// What a user volume holds can change under an unchanged key.
		in.Generation = proxy.Generation
	}
	d, err := decideCheck(ctx, r.Checker, in, proxy.Status.ConfigCheck,
		meta.FindStatusCondition(proxy.Status.Conditions, ConditionConfigValid))
	if err != nil {
		return false, false, err
	}
	o.recordCheck, o.configCheck = d.Record, d.Status
	if d.Invalid {
		o.invalid(ReasonCheckConfigFailed, d.Message)
	} else if d.Reason != "" {
		o.configValid = d.Valid()
		o.notReady(d.Reason, d.Message)
	}
	o.requeue = d.Requeue
	if d.Event != "" && r.Recorder != nil {
		r.Recorder.Event(proxy, corev1.EventTypeWarning, ReasonCheckConfigNotRun, d.Event)
	}
	if d.Held {
		o.configHash = ""
		return true, false, nil
	}
	verdict := d.Status
	if verdict == nil {
		verdict = proxy.Status.ConfigCheck
	}
	return false, policy == synapsev1alpha1.ConfigCheckOff || (verdict != nil && verdict.Result == synapsev1alpha1.ConfigCheckPassed), nil
}

// mayRunOtherImage says whether pods may still run an image other than the one
// the check used: the Deployment is about to change image, or a ReplicaSet
// with pods runs another.
func (r *SynapseProxyReconciler) mayRunOtherImage(ctx context.Context, proxy *synapsev1alpha1.SynapseProxy, want *appsv1.Deployment) (bool, error) {
	image := want.Spec.Template.Spec.Containers[0].Image
	var current appsv1.Deployment
	if err := r.Get(ctx, client.ObjectKeyFromObject(proxy), &current); err == nil {
		if cs := current.Spec.Template.Spec.Containers; len(cs) > 0 && cs[0].Image != image {
			return true, nil
		}
	} else if !apierrors.IsNotFound(err) {
		return false, err
	}
	var replicaSets appsv1.ReplicaSetList
	if err := r.List(ctx, &replicaSets, client.InNamespace(proxy.Namespace), client.MatchingLabels(proxySelector(proxy))); err != nil {
		return false, err
	}
	for i := range replicaSets.Items {
		rs := &replicaSets.Items[i]
		if cs := rs.Spec.Template.Spec.Containers; rs.Status.Replicas > 0 && len(cs) > 0 && cs[0].Image != image {
			return true, nil
		}
	}
	return false, nil
}

// acceptOrCollide accepts the set, or reports the object that is in the way.
func (r *SynapseProxyReconciler) acceptOrCollide(ctx context.Context, proxy *synapsev1alpha1.SynapseProxy, o *proxyOutcome, set *responsePageSet) (collided bool, err error) {
	message, err := r.acceptResponsePages(ctx, proxy, set)
	if err != nil || message == "" {
		return false, err
	}
	o.notReady(ReasonNameCollision, message)
	o.requeue = collisionRetry
	return true, nil
}

// acceptResponsePages writes the set that passed the check to the copy the
// routes controller reads. A nil set empties a copy that exists. A non-empty
// message says the name is taken by an object that is not the proxy's.
func (r *SynapseProxyReconciler) acceptResponsePages(ctx context.Context, proxy *synapsev1alpha1.SynapseProxy, set *responsePageSet) (string, error) {
	name := proxyResponsePagesName(proxy)
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: name.Namespace, Name: name.Name}}
	data := emptyResponsePagesData()
	if set != nil {
		data = set.acceptedData()
	} else {
		// With no pages the name is the user's to use.
		var existing corev1.ConfigMap
		if err := r.Get(ctx, name, &existing); err != nil {
			return "", client.IgnoreNotFound(err)
		}
		if !metav1.IsControlledBy(&existing, proxy) {
			return "", nil
		}
	}
	var taken string
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, cm, func() error {
		if !cm.CreationTimestamp.IsZero() && !metav1.IsControlledBy(cm, proxy) {
			taken = fmt.Sprintf("ConfigMap %q already exists and does not belong to this SynapseProxy", name.Name)
			return nil
		}
		cm.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(proxy, synapsev1alpha1.GroupVersion.WithKind("SynapseProxy"))}
		cm.Data = data
		return nil
	})
	return taken, err
}

// pagesSets is the named sets of pages, none for a nil set.
func pagesSets(pages *responsePageSet) []responsePageSetDef {
	if pages == nil {
		return nil
	}
	return pages.Sets
}

// proxyCheckInput is what checks the proxy's candidate config. The check sees
// that config and a stub routes file: no certificates, no sticky key, no
// data directory.
func proxyCheckInput(p *synapsev1alpha1.SynapseProxy, secretName, hash, apiKey string, policy synapsev1alpha1.ConfigCheckPolicy, pages *responsePageSet) checkInput {
	if pages != nil {
		hash += ":" + pages.Hash()
	}
	in := checkInput{
		Owner: p, Kind: "SynapseProxy", Image: p.Spec.Image, ConfigHash: hash, APIKey: apiKey, Policy: policy,
		RetryNotRun:      pages != nil,
		ImagePullSecrets: p.Spec.ImagePullSecrets, NodeSelector: p.Spec.NodeSelector,
		Tolerations: p.Spec.Tolerations, Affinity: p.Spec.Affinity,
		Args: []string{"--config", path.Join(proxyConfigDir, proxyConfigKey), "--check-config"},
		Volumes: []corev1.Volume{{Name: "config", VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{SecretName: secretName},
		}}},
		Mounts: []corev1.VolumeMount{{Name: "config", MountPath: proxyConfigDir, ReadOnly: true}},
		Companion: func(m metav1.ObjectMeta) client.Object {
			hostSets := map[string]string{}
			// The check reads the sets as a host chooses them.
			for _, set := range pagesSets(pages) {
				hostSets[set.Name+".check.invalid"] = set.Name
			}
			data := stubRoutesData(pages, hostSets)
			return &corev1.ConfigMap{ObjectMeta: m, Data: data}
		},
		CompanionVolume: "upstreams", CompanionMountPath: path.Dir(proxyUpstreamsFile),
	}
	volumes, mounts, unmirrored, suffix := proxyCheckMounts(&p.Spec)
	in.Volumes, in.Mounts = append(in.Volumes, volumes...), append(in.Mounts, mounts...)
	in.Unmirrored = unmirrored
	in.ConfigHash += suffix
	// The proxy reads its files as root, so a check of them does too.
	in.RunAsRoot = suffix != ""
	return in
}

// stubRoutesData is the data of a stub routes ConfigMap: the template files of
// pages and a routes file with no certificates, no sticky key and no paths.
// hostSets maps a host to the name of the set of pages it chooses.
func stubRoutesData(pages *responsePageSet, hostSets map[string]string) map[string]string {
	model := newRenderModel()
	model.pages = pages
	for host, set := range hostSets {
		model.hosts[host] = map[string]*routeCfg{}
		if model.hostPageSet == nil {
			model.hostPageSet = map[string]pageSetClaim{}
		}
		model.hostPageSet[host] = pageSetClaim{set: set}
	}
	data := pages.fileData()
	if data == nil {
		data = map[string]string{}
	}
	data[UpstreamsKey] = renderUpstreamsV2(model)
	return data
}

// routesCheckChanged passes an update that changes status.routesCheck.
func routesCheckChanged() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			o, ok1 := e.ObjectOld.(*synapsev1alpha1.SynapseProxy)
			n, ok2 := e.ObjectNew.(*synapsev1alpha1.SynapseProxy)
			return ok1 && ok2 && !reflect.DeepEqual(o.Status.RoutesCheck, n.Status.RoutesCheck)
		},
	}
}

// proxyProtocolTrust is the ProxyProtocolTrusted condition for a spec, or nil
// when there is nothing to say.
func proxyProtocolTrust(pp *synapsev1alpha1.ProxyProtocolSpec) *metav1.Condition {
	if pp == nil || !pp.Enabled {
		return nil
	}
	if len(pp.TrustedSources) == 0 {
		return &metav1.Condition{Type: ConditionProxyProtocolTrusted, Status: metav1.ConditionFalse, Reason: ReasonNoTrustedSources,
			Message: "spec.proxyProtocol.enabled is true and trustedSources is empty: Synapse 0.8.11 and newer ignores the PROXY protocol header from every peer, so the proxy sees the load balancer's address. Set spec.proxyProtocol.trustedSources."}
	}
	for _, entry := range pp.TrustedSources {
		if prefix, err := netip.ParsePrefix(entry); err == nil && prefix.Bits() == 0 {
			return &metav1.Condition{Type: ConditionProxyProtocolTrusted, Status: metav1.ConditionFalse, Reason: ReasonTrustsEveryPeer,
				Message: fmt.Sprintf("spec.proxyProtocol.trustedSources has %q, which trusts every peer: any client can forge its address with a PROXY protocol header", entry)}
		}
	}
	return nil
}
