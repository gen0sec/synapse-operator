package controllers

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// IngressReconciler is a minimal Kubernetes Ingress controller that
// renders matching Ingresses into a synapse legacy `upstreams.yaml`
// written to a local path. It is designed to run as a SIDECAR in the
// synapse-proxy pod, writing to a shared emptyDir that synapse
// inotify-hot-reloads (~2s) — fast enough to serve cert-manager's
// ephemeral HTTP-01 solver Ingresses, which a ConfigMap mount
// (~60s kubelet propagation) could not.
//
// Backends are addressed by in-cluster DNS
// (svc.namespace.svc.cluster.local:port), so no Service/Endpoint
// watching or ClusterIP resolution is needed. TLS termination certs
// are handled out-of-band (the synapse-proxy mounts the cert-manager
// Secret directly), so this controller only programs L7 routes.
//
// +kubebuilder:rbac:groups=networking.k8s.io,resources=ingresses,verbs=get;list;watch
// +kubebuilder:rbac:groups=networking.k8s.io,resources=ingresses/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=networking.k8s.io,resources=ingressclasses,verbs=get;list;watch
// +kubebuilder:rbac:groups=core,resources=services,verbs=get;list;watch
// +kubebuilder:rbac:groups=core,resources=secrets,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=core,resources=configmaps,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=get;list;watch;create;update;patch;delete
type IngressReconciler struct {
	client.Client
	// IngressClassName: only Ingresses whose spec.ingressClassName
	// equals this are programmed. cert-manager sets it on its solver
	// Ingress from the issuer's http01.ingress.ingressClassName.
	IngressClassName string
	// UpstreamsOutPath: where the rendered legacy upstreams.yaml is
	// atomically written (the shared emptyDir synapse reads).
	UpstreamsOutPath string
	// CertsOutDir: when set, referenced Ingress/Gateway TLS Secrets
	// are projected here as <stem>.crt/<stem>.key (the operator-owned
	// dir synapse's `certificates` points at; synapse inotify-hot-
	// reloads it). Empty ⇒ multi-cert disabled (legacy static mount).
	CertsOutDir string
	// CertsOutSecret is the central-mode analogue of CertsOutDir: when
	// set, referenced Ingress/Gateway TLS Secrets are projected into this
	// Secret as <stem>.crt/<stem>.key data keys (mirrors
	// UpstreamsOutConfigMap). The separate synapse-proxy pod mounts this
	// Secret as its certificates dir, so certs are operator-owned and
	// auto-wired from Ingress TLS — no hand-maintained projected-volume
	// list. The Secret's Data is replaced on every changed render, so
	// removed certs are pruned. Takes precedence over CertsOutDir.
	CertsOutSecret types.NamespacedName
	// ClusterDomain for backend FQDNs (default cluster.local).
	ClusterDomain string
	// StickySecretFile is the path, in the proxy's pods, of the key sticky
	// sessions sign with. Empty, there is none: Synapse refuses a file that
	// turns sticky sessions on without one, so the annotation is ignored and
	// said so on the object that carries it.
	StickySecretFile string
	// SignalReload: after a changed render, SIGHUP the co-located
	// synapse process to deterministically trigger an upstreams
	// re-read (requires the pod's shareProcessNamespace:true). Set
	// for the long-running sidecar; off for the --render-once
	// initContainer (synapse isn't running yet).
	SignalReload bool
	// RenderExtra, when set, is called on every render with the routes and
	// certificates of the Ingresses already in the model, to add its own
	// before anything is written. It is how a SynapseProxy's Gateways get
	// into the same output as its Ingresses.
	RenderExtra func(ctx context.Context, m *renderModel) error
	// HostOwnership gives a host to the namespace whose object claimed it
	// first: another namespace's rule, server-alias or TLS host for it is
	// left out and reported. Off, the first source in render order wins.
	HostOwnership bool
	// GatewayHSTSDelegation lets an HTTPRoute set the HSTS of a host that
	// the namespace of the Gateway it attached with owns, though the route
	// is in another namespace. Off, only the owner's own objects do.
	GatewayHSTSDelegation bool
	// ExtraClaims, when set, is called when HostOwnership is on, for the
	// claims of what RenderExtra brings, so that they are resolved with
	// the Ingresses'.
	ExtraClaims func() []hostClaim
	// HostClaims, when named, is the ConfigMap that says when each claim
	// was first seen, so that a claim is aged by that and not by the
	// creationTimestamp of the object that makes it; see host_claims.go.
	// Used when HostOwnership is on.
	HostClaims types.NamespacedName
	// LedgerReader reads the ledger without a cache. nil ⇒ Client.
	LedgerReader client.Reader
	// RecordClaims says this reconciler writes the ledger. Without it the
	// ledger is read, and a claim it does not hold is aged as new.
	RecordClaims bool
	// EventsOn is the object the ledger's events are about: the proxy. nil
	// ⇒ the ledger ConfigMap, which may not exist yet.
	EventsOn runtime.Object
	// DefaultUpstreamTLS is the proxy-wide upstream_tls. nil ⇒ none.
	DefaultUpstreamTLS *DefaultUpstreamTLS
	// DefaultHSTS is the proxy-wide hsts. nil ⇒ none.
	DefaultHSTS *DefaultHSTS
	// DefaultForwardedFor and DefaultCircuitBreaker are the proxy-wide route
	// switches. nil ⇒ none.
	DefaultForwardedFor, DefaultCircuitBreaker *bool

	// ResponsePages is the proxy-wide set of response pages, nil for none.
	// Its files go into the routes ConfigMap beside the routes file.
	ResponsePages *responsePageSet
	// Clock is where "now" comes from. nil ⇒ time.Now.
	Clock func() time.Time

	// GatewayAPI: also reconcile Gateway API (GatewayClass/Gateway/
	// HTTPRoute) into the same upstreams.yaml. Requires the Gateway
	// API CRDs to be installed.
	GatewayAPI bool
	// StatusAddresses, when non-empty, are published on every matched
	// Ingress's .status.loadBalancer.ingress (IP-parseable entries as
	// IP, others as Hostname) after a successful render. Empty ⇒ no
	// status is published (never a bogus address).
	StatusAddresses []string
	// ReloadProcessName is the argv0 basename of the co-located proxy
	// to SIGHUP (default "synapse").
	ReloadProcessName string
	// ReloadDebounce coalesces SIGHUP bursts: leading edge fires
	// immediately, further changes within the window collapse into a
	// single trailing fire so the final state is always applied. 0 ⇒
	// every changed render signals immediately (no debounce).
	ReloadDebounce time.Duration
	// Recorder emits Kubernetes Events on the Ingress/HTTPRoute
	// objects. nil in --render-once mode (no manager).
	Recorder record.EventRecorder
	// IsLeader gates writes to SHARED cluster status (GatewayClass/
	// Gateway/HTTPRoute status, Ingress .status.loadBalancer) so that
	// with >1 proxy replica only one sidecar churns those objects.
	// Per-pod work (render + SIGHUP) is NEVER gated. nil ⇒ always
	// leader (single-writer / --render-once / tests: unchanged).
	IsLeader func() bool
	// UpstreamsOutConfigMap, when set, switches the reconciler from
	// "write upstreams.yaml to UpstreamsOutPath + SIGHUP a co-located
	// synapse process" (sidecar mode) to "write upstreams.yaml to this
	// ConfigMap" (central-controller mode). The ConfigMap is created
	// if missing and the `upstreams.yaml` key is overwritten on every
	// changed render. SignalReload has no effect in central mode —
	// synapse reads through a ConfigMap mount and reloads via its own
	// inotify/poll machinery. Cannot be combined with `UpstreamsOutPath`.
	UpstreamsOutConfigMap types.NamespacedName
	// UpstreamsCADir: with UpstreamsOutConfigMap, the absolute directory
	// the proxies read the ca-*.pem files from. Empty means the directory
	// of the SynapseProxy mount.
	UpstreamsCADir string
	// ResolveBackendClusterIPs swaps the `<svc>.<ns>.svc.<ClusterDomain>`
	// FQDN that `backendAddr` would normally emit for an Ingress
	// backend with the Service's `spec.clusterIP`. Cuts the DNS round-
	// trip that pingora's `HttpPeer::new` does on every connection.
	// Services without a ClusterIP (headless, ExternalName) pass through
	// as FQDNs — synapse-proxy's in-process DNS cache handles them.
	ResolveBackendClusterIPs bool
	// ResolveBackendEndpoints renders the READY pod IPs from EndpointSlices
	// instead of a single Service address, so the proxy load-balances
	// straight to pods and a pod replacement re-renders immediately rather
	// than waiting out synapse's DNS cache TTL. Falls back to ClusterIP/FQDN
	// whenever the endpoint set is missing or empty.
	ResolveBackendEndpoints bool
	// IngressClassMatch, when set, decides which class names are served, in
	// place of the comparison with IngressClassName. It is a function and
	// not a list so that "serves no class" is a matcher returning false,
	// never an empty value that falls back to IngressClassName.
	IngressClassMatch func(className string) bool
	// OwnerRef, when set, is made the controller of the upstreams ConfigMap
	// and the certs Secret, so both are removed with their owner. An object
	// that already exists under either name without that controller is left
	// alone and the render fails, and the render reports on per-owner gauges
	// rather than the process-wide ones.
	OwnerRef *metav1.OwnerReference

	ready      atomic.Bool
	reloadOnce sync.Once
	signaler   *ReloadSignaler

	// renderMu lets one render at a time own events. A pass keeps its Events
	// there until it is known to be the last.
	renderMu sync.Mutex
	events   atomic.Pointer[eventBuffer]
}

// usesConfigMapOutput reports whether the reconciler is in central
// mode (writes to a ConfigMap instead of a file).
func (r *IngressReconciler) usesCertsSecretOutput() bool {
	return r.CertsOutSecret.Name != ""
}

func (r *IngressReconciler) usesConfigMapOutput() bool {
	return r.UpstreamsOutConfigMap.Name != ""
}

func (r *IngressReconciler) Reconcile(ctx context.Context, _ ctrl.Request) (ctrl.Result, error) {
	logger := ctrl.LoggerFrom(ctx).WithName("ingress")
	var certsFailed int
	var claimsNotRecorded bool
	changed, n, h, err := r.renderCounting(ctx, &certsFailed, &claimsNotRecorded)
	if err != nil {
		return ctrl.Result{}, err
	}
	if changed {
		logger.Info("rendered synapse upstreams",
			"ingresses", n, "hosts", h, "path", r.UpstreamsOutPath)
	}
	if certsFailed > 0 || claimsNotRecorded {
		return ctrl.Result{RequeueAfter: time.Minute}, nil
	}
	return ctrl.Result{}, nil
}

// RenderOnce does a single list+render+write then returns — used by
// the initContainer so synapse starts with the real upstreams.yaml
// already in place (avoids synapse's 2s startup file-watch debounce
// dropping the first dynamic render).
func (r *IngressReconciler) RenderOnce(ctx context.Context) error {
	_, n, h, err := r.render(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("render-once: ingresses=%d hosts=%d -> %s\n", n, h, r.UpstreamsOutPath)
	return nil
}

// ingressWithSettings is one of our Ingresses with its annotations read.
type ingressWithSettings struct {
	ing *networkingv1.Ingress
	a   annSettings
}

// render lists all matching Ingresses and rewrites upstreams.yaml.
// Returns (changed, matchedIngresses, hosts, err).
func (r *IngressReconciler) render(ctx context.Context) (bool, int, int, error) {
	return r.renderCounting(ctx, new(int), new(bool))
}

// renderCounting is render that also reports in *certsFailed how many
// certificates it could not write, and in *claimsNotRecorded whether the claim
// ledger could not be written. The caller owns both, so renders that run at
// the same time cannot hide each other's failures.
func (r *IngressReconciler) renderCounting(ctx context.Context, certsFailed *int, claimsNotRecorded *bool) (bool, int, int, error) {
	r.renderMu.Lock()
	defer r.renderMu.Unlock()
	mRenderTotal.Inc()
	// A render that does not fit the routes ConfigMap is done again without
	// the CA file added last, until it fits or no CA file is left. Only the
	// last pass speaks: its Events are sent, and the drops are told only when
	// the render succeeds, since a failed render leaves the old CA in place.
	ps := &renderState{blocked: map[string]struct{}{}, drops: &eventBuffer{}}
	for {
		pass := &eventBuffer{}
		changed, matched, hosts, err := func() (bool, int, int, error) {
			r.events.Store(pass)
			defer r.events.Store(nil)
			return r.renderPass(ctx, certsFailed, claimsNotRecorded, ps)
		}()
		if errors.Is(err, errCADropped) {
			continue
		}
		pass.send(r.Recorder)
		if err == nil {
			ps.drops.send(r.Recorder)
		}
		return changed, matched, hosts, err
	}
}

// errCADropped says renderPass dropped a CA file and wants another pass.
var errCADropped = errors.New("a CA file was dropped to fit the routes ConfigMap")

// renderState is what the passes of one render share.
type renderState struct {
	// blocked holds the CA files the passes have dropped.
	blocked map[string]struct{}
	// drops holds the Events of the dropped CA files.
	drops *eventBuffer
	// claims is the outcome of ageClaims, once it has run. It changes the
	// ledger and tells of what it dropped, so it runs in the first pass only.
	claims     []hostClaim
	claimsAged bool
	// certsDone says the certificates were projected, which also tells of
	// the ones that failed, so it is done in the first pass only.
	certsDone bool
}

// renderPass is one render. It skips the CA files in ps.blocked, and adds the
// one it drops to it.
func (r *IngressReconciler) renderPass(ctx context.Context, certsFailed *int, claimsNotRecorded *bool, ps *renderState) (bool, int, int, error) {
	blocked := ps.blocked
	var list networkingv1.IngressList
	if err := r.List(ctx, &list); err != nil {
		mRenderErrTotal.Inc()
		return false, 0, 0, fmt.Errorf("list ingresses: %w", err)
	}

	// Whole config is rebuilt from scratch every reconcile:
	// idempotent and self-healing. ACME HTTP-01 challenge paths are
	// special-cased into solvers (see routes.go): each is written as a
	// path of the host that serves its name, since synapse tries
	// `internal_paths` BEFORE any host and one entry there would send
	// every challenge to one solver. Per-Ingress annotations configure
	// upstream settings.
	logger := ctrl.LoggerFrom(ctx).WithName("ingress")
	m := newRenderModel()
	m.stickySecretFile = r.StickySecretFile
	m.caBlocked = blocked
	// The proxy-wide CA goes first: it then meets only its own size cap, and
	// the CAs of the routes count after it.
	r.resolveDefaultUpstreamTLS(ctx, m)
	r.resolveDefaultHSTS(m)
	m.defaultForwardedFor, m.defaultCircuitBreaker = r.DefaultForwardedFor, r.DefaultCircuitBreaker
	if r.usesConfigMapOutput() {
		m.pages = r.ResponsePages
		m.pageBytes = r.ResponsePages.size()
	}

	// Deterministic source order: Ingresses sorted by ns/name and
	// processed BEFORE HTTPRoutes (first-writer-wins in addRoute), so
	// the rendered config is reproducible regardless of informer
	// ordering and Ingress beats Gateway on a host+path conflict.
	sort.Slice(list.Items, func(i, j int) bool {
		a, b := &list.Items[i], &list.Items[j]
		if a.Namespace != b.Namespace {
			return a.Namespace < b.Namespace
		}
		return a.Name < b.Name
	})

	defaultOurs := r.defaultClassIsOurs(ctx)

	matched := 0
	var matchedIngs []*networkingv1.Ingress
	var ours []ingressWithSettings
	for i := range list.Items {
		ing := &list.Items[i]
		if !r.isOurs(ing, defaultOurs) {
			continue
		}
		matched++
		matchedIngs = append(matchedIngs, ing)
		a := parseAnnotations(ing.Annotations)
		r.dropStickyWithoutKey(ing, &a)
		if a.sticky {
			m.sticky = true
		}
		ours = append(ours, ingressWithSettings{ing: ing, a: a})
	}

	if r.HostOwnership {
		var claims []hostClaim
		for _, o := range ours {
			claims = append(claims, ingressClaims(o.ing, o.a)...)
		}
		if r.ExtraClaims != nil {
			claims = append(claims, r.ExtraClaims()...)
		}
		if !ps.claimsAged {
			var err error
			r.unbuffered(func() { claims, err = r.ageClaims(ctx, claims, claimsNotRecorded) })
			if err != nil {
				mRenderErrTotal.Inc()
				return false, 0, 0, err
			}
			ps.claims, ps.claimsAged = claims, true
		}
		claims = ps.claims
		m.owners = resolveHostOwners(claims)
	}
	var served, refusedIngs []*networkingv1.Ingress
	for _, ing := range matchedIngs {
		if m.fullyRefused(ing) {
			refusedIngs = append(refusedIngs, ing)
		} else {
			served = append(served, ing)
		}
	}

	for _, o := range ours {
		ing, a := o.ing, o.a
		refused := map[string]bool{}
		allowed := func(host string) bool { return r.hostAllowed(logger, m, ing, host, refused) }
		// An alias that is no host name Synapse's v2 file takes is left out
		// here, `*` and `www.*` included.
		a.serverAliases = slices.DeleteFunc(a.serverAliases, func(alias string) bool {
			problem := hostProblem(alias)
			if alias == "" || problem == "" {
				return false
			}
			logger.Info("server-alias ignored: not a host name Synapse takes",
				"alias", alias, "ingress", ing.Namespace+"/"+ing.Name, "problem", problem)
			r.emit(ing, corev1.EventTypeWarning, "InvalidServerAlias",
				"server-alias %s cannot be used as a host: %s; this alias is ignored", alias, problem)
			return true
		})
		a.serverAliases = slices.DeleteFunc(a.serverAliases, func(alias string) bool { return !allowed(alias) })
		r.reportRedirectCode(ctx, ing, a)
		r.reportUpstreamTLS(ctx, ing, a)
		r.reportRouteSwitches(ctx, ing, a)
		r.reportHSTS(ing, a)
		r.resolveUpstreamCA(ctx, m, ing, &a)
		// spec.tls → project each Secret. Empty Hosts ⇒ the cert
		// applies to this Ingress's rule hosts (Kubernetes semantics).
		for _, t := range ing.Spec.TLS {
			if t.SecretName == "" {
				continue
			}
			hosts := t.Hosts
			if len(hosts) == 0 {
				for _, rl := range ing.Spec.Rules {
					if rl.Host != "" {
						hosts = append(hosts, rl.Host)
					}
				}
			}
			if len(hosts) == 0 {
				stem, _ := certStem("", ing.Namespace, t.SecretName)
				m.addCert("", stem, ing.Namespace, t.SecretName, ing)
				continue
			}
			for _, h := range hosts {
				if !allowed(h) {
					continue
				}
				if stem, bound := certStem(h, ing.Namespace, t.SecretName); bound {
					m.addCert(h, stem, ing.Namespace, t.SecretName, ing)
				} else {
					m.addCert("", stem, ing.Namespace, t.SecretName, ing)
				}
			}
		}
		for _, rule := range ing.Spec.Rules {
			host := rule.Host
			if host == "" || rule.HTTP == nil || !allowed(host) {
				continue
			}
			// ssl-passthrough: synapse routes the raw TLS stream to a
			// single TCP upstream (synapse sees no L7). Path-level
			// settings on the Ingress are ignored — passthrough is
			// SNI-only. Use the first resolvable path's backend as the
			// passthrough target; warn on conflicts.
			if a.passthrough {
				var ptAddr string
				for _, p := range rule.HTTP.Paths {
					if addr, ok := r.backendAddr(ctx, ing.Namespace, p.Backend); ok {
						ptAddr = addr
						break
					}
				}
				if ptAddr == "" {
					mBackendUnresolved.Inc()
					r.emit(ing, corev1.EventTypeWarning, "BackendUnresolved",
						"Ingress backend on passthrough host %q could not be resolved", host)
					continue
				}
				if !m.addPassthroughHost(host, ptAddr) {
					logger.Info("passthrough host claim ignored (first-writer-wins)",
						"host", host, "ingress", ing.Namespace+"/"+ing.Name)
					mRouteConflicts.Inc()
					r.emit(ing, corev1.EventTypeWarning, "RouteConflict",
						"passthrough host %s already claimed (first-writer-wins, terminate route or earlier passthrough); this rule is ignored", host)
				}
				continue
			}
			for _, p := range rule.HTTP.Paths {
				servers, ok := r.backendServers(ctx, ing.Namespace, p.Backend)
				if !ok {
					mBackendUnresolved.Inc()
					r.emit(ing, corev1.EventTypeWarning, "BackendUnresolved",
						"Ingress backend on host %q could not be resolved (no Service, or named port not found)", host)
					continue
				}
				// A back-end that is verified is checked against the name of
				// its Service unless the Ingress names another.
				a := a
				if a.upstreamTLS.sni == "" {
					a.upstreamTLS.sni = defaultSNI(ing.Namespace, p.Backend.Service.Name, r.ClusterDomain)
				}
				path := p.Path
				if path == "" {
					path = "/"
				}
				// nginx `use-regex: "true"`: the path is a POSIX regex →
				// render a synapse match_expr regex route (under the primary host
				// and any server-aliases). Otherwise fall through to prefix/Exact.
				if a.useRegex {
					// As Synapse's engine will read it, or not at all: an
					// expression it cannot compile is an error in a v2 file,
					// and the file is every route there is.
					written, ok := r.canonicalRegexPath(logger, ing, path, " on host "+host)
					if !ok {
						continue
					}
					path = written
					if m.addRegexRoute(host, path, servers, a, nil, nil) {
						r.routeProgrammed(m, ing, host, a, "")
					} else {
						logger.Info("regex route conflict ignored (first-writer-wins)",
							"host", host, "regex", path, "ingress", ing.Namespace+"/"+ing.Name)
						mRouteConflicts.Inc()
						r.emit(ing, corev1.EventTypeWarning, "RouteConflict",
							"host %s regex %s already programmed by an earlier source (first-writer-wins); this rule is ignored", host, path)
					}
					for _, alias := range a.serverAliases {
						if alias == "" || alias == host {
							continue
						}
						if m.addRegexRoute(alias, path, servers, a, nil, nil) {
							r.routeProgrammed(m, ing, alias, a, "")
						} else {
							logger.Info("regex route conflict ignored on server-alias (first-writer-wins)",
								"host", alias, "regex", path, "ingress", ing.Namespace+"/"+ing.Name, "primary_host", host)
							mRouteConflicts.Inc()
							r.emit(ing, corev1.EventTypeWarning, "RouteConflict",
								"server-alias %s regex %s already programmed by an earlier source (first-writer-wins); this alias is ignored", alias, path)
						}
					}
					continue
				}
				if p.PathType != nil && *p.PathType == networkingv1.PathTypeExact {
					logger.Info("Ingress Exact pathType is approximated as a prefix (synapse matches longest-prefix)",
						"ingress", ing.Namespace+"/"+ing.Name, "host", host, "path", path)
					mUnsupportedMatch.Inc()
					r.emit(ing, corev1.EventTypeWarning, "UnsupportedMatch",
						"Exact pathType on host %s path %s is approximated as a prefix (synapse matches longest-prefix)", host, path)
				}
				if strings.HasPrefix(path, acmeChallengePrefix) {
					// The solver keeps Service addressing rather than
					// pinning one pod.
					if addr, ok := r.backendAddr(ctx, ing.Namespace, p.Backend); ok {
						m.addSolver(host, path, addr)
						m.solverFrom(ing, host)
					}
					continue
				}
				if m.addRoute(host, path, servers, a, nil, nil) {
					r.routeProgrammed(m, ing, host, a, "")
				} else {
					logger.Info("route conflict ignored (first-writer-wins)",
						"host", host, "path", path, "ingress", ing.Namespace+"/"+ing.Name)
					mRouteConflicts.Inc()
					r.emit(ing, corev1.EventTypeWarning, "RouteConflict",
						"host %s path %s already programmed by an earlier source (first-writer-wins); this rule is ignored", host, path)
				}
				// server-alias: program the same route under each alias host.
				// Same FIRST-WRITER-WINS semantics on conflict; same backend
				// and annotation-derived settings as the primary host.
				for _, alias := range a.serverAliases {
					if alias == "" || alias == host {
						continue
					}
					if m.addRoute(alias, path, servers, a, nil, nil) {
						r.routeProgrammed(m, ing, alias, a, "")
					} else {
						logger.Info("route conflict ignored on server-alias (first-writer-wins)",
							"host", alias, "path", path, "ingress", ing.Namespace+"/"+ing.Name, "primary_host", host)
						mRouteConflicts.Inc()
						r.emit(ing, corev1.EventTypeWarning, "RouteConflict",
							"server-alias %s path %s already programmed by an earlier source (first-writer-wins); this alias is ignored", alias, path)
					}
				}
			}
		}
	}

	if r.GatewayAPI {
		matched += r.renderGateways(ctx, m)
	}
	if r.RenderExtra != nil {
		if err := r.RenderExtra(ctx, m); err != nil {
			mRenderErrTotal.Inc()
			return false, 0, 0, err
		}
	}

	m.holdOwnedHosts(logger)

	// A solver that the file has no place for, now that every host is
	// known.
	for _, s := range m.solverSources {
		if by, ok := m.solverHost(s.host); !ok {
			logger.Info("solver ignored: its host is passed through",
				"host", s.host, "passthrough_host", by, "from", s.obj.GetNamespace()+"/"+s.obj.GetName())
			r.emit(s.obj, corev1.EventTypeWarning, "SolverUnreachable",
				"host %s is passed through as %s, and no path of a passthrough host is served; this challenge is not answered", s.host, by)
		}
	}

	// Project referenced TLS Secrets. Central mode (CertsOutSecret set)
	// writes them into a Secret the separate proxy pod mounts; sidecar
	// mode writes <stem>.crt/<stem>.key into the shared CertsOutDir. Both
	// are per-pod, never leader-gated (mirrors the upstreams file-vs-CM
	// split); synapse inotify-hot-reloads certs independently of SIGHUP.
	if !ps.certsDone {
		var cerr error
		r.unbuffered(func() {
			if r.usesCertsSecretOutput() {
				if _, _, cerr = r.projectCertsToSecret(ctx, m); cerr != nil {
					cerr = fmt.Errorf("project certs to secret: %w", cerr)
				}
				return
			}
			var failed int
			if _, _, failed, cerr = r.writeCerts(ctx, m); cerr != nil {
				cerr = fmt.Errorf("project certs: %w", cerr)
				return
			}
			*certsFailed = failed
		})
		if cerr != nil {
			mRenderErrTotal.Inc()
			return false, matched, len(m.hosts), cerr
		}
		ps.certsDone = true
	}

	hosts, routes := 0, 0
	for _, paths := range m.hosts {
		hosts++
		routes += len(paths)
	}
	hosts += len(m.passthroughHosts)

	if m.caErr != nil {
		mRenderErrTotal.Inc()
		return false, matched, hosts, fmt.Errorf("read CA: %w", m.caErr)
	}
	yaml := renderUpstreamsV2(m)
	pageBytes := m.pageBytes
	if r.usesConfigMapOutput() && pageBytes > 0 && len(yaml)+m.caBytes+pageBytes > maxRoutesConfigMapBytes {
		// The pages go before any CA: a page change must not change which
		// upstreams are verified.
		m.pages, m.pageBytes = nil, 0
		yaml = renderUpstreamsV2(m)
		r.emit(r.EventsOn, corev1.EventTypeWarning, "ResponsePagesTooLarge",
			"the response pages (%d bytes) do not fit the routes ConfigMap, which holds %d bytes; Synapse serves its built-in pages", pageBytes, maxRoutesConfigMapBytes)
	}
	if r.usesConfigMapOutput() && len(yaml)+m.caBytes+m.pageBytes > maxRoutesConfigMapBytes {
		var dropped bool
		r.eventsInto(ps.drops, func() { dropped = r.dropLastCA(m, blocked) })
		if dropped {
			return false, 0, 0, errCADropped
		}
		mRenderErrTotal.Inc()
		msg := fmt.Sprintf("RoutesTooLarge: the routes file is %d bytes, over the %d the routes ConfigMap may hold", len(yaml), maxRoutesConfigMapBytes)
		if pageBytes > 0 {
			msg += fmt.Sprintf(" (%d bytes of response pages are not served)", pageBytes)
		}
		return false, matched, hosts, errors.New(msg)
	}
	var (
		changed bool
		err     error
	)
	if r.usesConfigMapOutput() {
		changed, err = r.writeConfigMapIfChanged(ctx, yaml, m.caFiles, m.pages.fileData())
		if err != nil {
			mRenderErrTotal.Inc()
			return false, matched, hosts, fmt.Errorf("write configmap %s/%s: %w",
				r.UpstreamsOutConfigMap.Namespace, r.UpstreamsOutConfigMap.Name, err)
		}
	} else {
		// The CA files first: the routes file names them, and Synapse reads
		// it as soon as it is renamed into place.
		dir := filepath.Dir(r.UpstreamsOutPath)
		if err = os.MkdirAll(dir, 0o755); err == nil {
			err = writeCAFiles(dir, m.caFiles)
		}
		if err != nil {
			mRenderErrTotal.Inc()
			return false, matched, hosts, fmt.Errorf("write CA files in %s: %w", dir, err)
		}
		changed, err = writeIfChanged(r.UpstreamsOutPath, yaml)
		if err != nil {
			mRenderErrTotal.Inc()
			return false, matched, hosts, fmt.Errorf("write %s: %w", r.UpstreamsOutPath, err)
		}
		if err = pruneCAFiles(dir, m.caFiles); err != nil {
			logger.Error(err, "could not remove stale CA files", "dir", dir)
		}
	}

	if r.OwnerRef != nil {
		mProxyHosts.WithLabelValues(r.UpstreamsOutConfigMap.Namespace, r.OwnerRef.Name).Set(float64(hosts))
		mProxyRoutes.WithLabelValues(r.UpstreamsOutConfigMap.Namespace, r.OwnerRef.Name).Set(float64(routes))
	} else {
		mHosts.Set(float64(hosts))
		mRoutes.Set(float64(routes))
		mLastRenderTS.SetToCurrentTime()
	}
	if changed {
		mRenderChangedTotal.Inc()
		// SignalReload only makes sense in sidecar mode — central mode
		// has no co-located synapse process to signal. The proxy that
		// mounts the rendered ConfigMap reloads via its own machinery.
		if r.SignalReload && !r.usesConfigMapOutput() {
			r.signalReload(ctx)
		}
		for _, ing := range served {
			r.emit(ing, corev1.EventTypeNormal, "Programmed",
				"programmed into synapse upstreams (%d hosts, %d routes)", hosts, routes)
		}
	}
	r.publishStatus(ctx, served, refusedIngs)

	if r.ready.CompareAndSwap(false, true) && r.OwnerRef == nil {
		mReady.Set(1)
	}
	return changed, matched, hosts, nil
}

// fullyRefused reports whether ing names a host in its rules and the
// namespace of ing may use none of them. Such an Ingress has no route in the
// file; one that keeps any host is served.
func (m *renderModel) fullyRefused(ing *networkingv1.Ingress) bool {
	named := false
	for _, rule := range ing.Spec.Rules {
		if rule.Host == "" {
			continue
		}
		named = true
		if m.owners.allows(rule.Host, ing.Namespace) {
			return false
		}
	}
	return named
}

// hostAllowed reports whether the namespace of ing may use host. A host it
// may not use is said once per Ingress, to the Ingress, in the log and in the
// counter.
func (r *IngressReconciler) hostAllowed(logger logr.Logger, m *renderModel, ing *networkingv1.Ingress, host string, said map[string]bool) bool {
	if m.owners != nil && host != "" && !validClaimHost(host) {
		// Not a host name, and so no claim to compare: it is not passed as
		// unowned either.
		if said[host] {
			return false
		}
		said[host] = true
		logger.Info("host ignored: not a host name", "host", host, "ingress", ing.Namespace+"/"+ing.Name)
		r.emit(ing, corev1.EventTypeWarning, "InvalidHostname",
			"host %q is not a host name; this Ingress's use of it is ignored", host)
		return false
	}
	if m.owners.allows(host, ing.Namespace) {
		return true
	}
	key := hostKey(host)
	if said[key] {
		return false
	}
	said[key] = true
	owner, _ := m.owners.owner(host)
	logger.Info("host ignored: it belongs to another namespace",
		"host", host, "owner", owner, "ingress", ing.Namespace+"/"+ing.Name)
	mHostConflicts.Inc()
	r.emit(ing, corev1.EventTypeWarning, "HostnameConflict",
		"host %s belongs to namespace %s, which had it first; this Ingress's use of it is ignored", host, owner)
	return false
}

// isOurs reports whether this Ingress is served by us. Precedence
// follows Kubernetes: an explicit spec.ingressClassName wins (must
// equal ours); otherwise the legacy kubernetes.io/ingress.class
// annotation is honored; otherwise it falls to the default
// IngressClass (defaultOurs, resolved once per render).
func (r *IngressReconciler) isOurs(ing *networkingv1.Ingress, defaultOurs bool) bool {
	if ing.Spec.IngressClassName != nil {
		return r.servesClass(*ing.Spec.IngressClassName)
	}
	if v := strings.TrimSpace(ing.Annotations["kubernetes.io/ingress.class"]); v != "" {
		return r.servesClass(v)
	}
	return defaultOurs
}

// servesClass reports whether Ingresses of the named class are ours.
func (r *IngressReconciler) servesClass(name string) bool {
	if r.IngressClassMatch != nil {
		return r.IngressClassMatch(name)
	}
	return name == r.IngressClassName
}

// defaultClassIsOurs is true when an IngressClass annotated
// ingressclass.kubernetes.io/is-default-class=true is controlled by
// us (spec.controller == ControllerName) — so Ingresses with neither
// spec.ingressClassName nor the legacy annotation are ours. With
// IngressClassMatch set, that default class must also be one it serves.
func (r *IngressReconciler) defaultClassIsOurs(ctx context.Context) bool {
	var icl networkingv1.IngressClassList
	if err := r.List(ctx, &icl); err != nil {
		return false
	}
	for i := range icl.Items {
		ic := &icl.Items[i]
		if ic.Spec.Controller != ControllerName {
			continue
		}
		if ic.Annotations["ingressclass.kubernetes.io/is-default-class"] != "true" {
			continue
		}
		if r.IngressClassMatch == nil || r.IngressClassMatch(ic.Name) {
			return true
		}
	}
	return false
}

// leader reports whether this instance may write shared cluster
// status. nil gate ⇒ always leader (unchanged single-writer behavior).
func (r *IngressReconciler) leader() bool {
	return r.IsLeader == nil || r.IsLeader()
}

// dropStickyWithoutKey turns sticky sessions off for an object when there is
// no key file to name, and says so on the object.
func (r *IngressReconciler) dropStickyWithoutKey(obj client.Object, a *annSettings) {
	if !a.sticky || r.StickySecretFile != "" {
		return
	}
	a.sticky = false
	r.emit(obj, corev1.EventTypeWarning, "StickySessionsUnavailable",
		"sticky sessions need a signing key file the proxy mounts; this deployment mode has none, so the annotation is ignored")
}

// reportRedirectCode tells obj that its redirect code was refused, when it was.
func (r *IngressReconciler) reportRedirectCode(ctx context.Context, obj client.Object, a annSettings) {
	if a.redirectCodeRefused == "" {
		return
	}
	ctrl.LoggerFrom(ctx).Info("redirect code ignored: not one Synapse serves",
		"code", a.redirectCodeRefused, "object", obj.GetNamespace()+"/"+obj.GetName())
	r.emit(obj, corev1.EventTypeWarning, "InvalidRedirectCode",
		"redirect code %q is not one of 301, 302, 303, 307, 308; the redirect uses its default", a.redirectCodeRefused)
}

// reportUpstreamTLS says which upstream-tls annotations of obj were refused.
// The route keeps the default for each.
func (r *IngressReconciler) reportUpstreamTLS(ctx context.Context, obj client.Object, a annSettings) {
	for _, refused := range a.upstreamTLS.refused {
		ctrl.LoggerFrom(ctx).Info("upstream TLS annotation ignored",
			"annotation", refused, "object", obj.GetNamespace()+"/"+obj.GetName())
		r.emit(obj, corev1.EventTypeWarning, "InvalidUpstreamTLS",
			"annotation %s cannot be used; the route keeps the default", refused)
	}
}

// reportRouteSwitches says which route-switch annotations of obj were refused.
// The route keeps Synapse's default for each.
func (r *IngressReconciler) reportRouteSwitches(ctx context.Context, obj client.Object, a annSettings) {
	for _, refused := range a.routeSwitchRefused {
		ctrl.LoggerFrom(ctx).Info("route switch annotation ignored",
			"annotation", refused, "object", obj.GetNamespace()+"/"+obj.GetName())
		r.emit(obj, corev1.EventTypeWarning, "InvalidRouteSetting",
			"annotation %s is not true or false; the route keeps the default", refused)
	}
}

// reportUnsupportedAnnotations says which annotations of an HTTPRoute were
// refused, each with what to use instead. The route is served without them.
func (r *IngressReconciler) reportUnsupportedAnnotations(ctx context.Context, obj client.Object, refused []string) {
	for _, why := range refused {
		ctrl.LoggerFrom(ctx).Info("annotation not supported on an HTTPRoute",
			"annotation", why, "object", obj.GetNamespace()+"/"+obj.GetName())
		r.emit(obj, corev1.EventTypeWarning, "AnnotationNotSupported",
			"annotation %s; it is ignored", why)
	}
}

// reportGatewayEvents raises the warnings the translation found for the
// annotations of an HTTPRoute.
func (r *IngressReconciler) reportGatewayEvents(ctx context.Context, obj client.Object, events []gwEvent) {
	for _, e := range events {
		ctrl.LoggerFrom(ctx).Info("annotation of an HTTPRoute not carried out",
			"reason", e.reason, "detail", e.message, "object", obj.GetNamespace()+"/"+obj.GetName())
		r.emit(obj, corev1.EventTypeWarning, e.reason, "%s", e.message)
	}
}

// canonicalRegexPath returns the regex path as Synapse's engine will read it.
// An expression it cannot compile is reported as UnsupportedMatch on obj and
// not returned: one such expression makes Synapse refuse the whole file.
// where is appended to the event text.
func (r *IngressReconciler) canonicalRegexPath(logger logr.Logger, obj client.Object, path, where string) (string, bool) {
	written, err := canonicalRegex(path)
	if err != nil {
		logger.Info("regex path ignored: not a regular expression Synapse takes",
			"regex", path, "object", obj.GetNamespace()+"/"+obj.GetName(), "error", err.Error())
		mUnsupportedMatch.Inc()
		r.emit(obj, corev1.EventTypeWarning, "UnsupportedMatch",
			"path %s%s cannot be used as a regular expression: %v; this path is ignored", path, where, err)
		return "", false
	}
	return written, true
}

// emit records a Kubernetes Event on obj (no-op when there is no
// recorder, e.g. --render-once).
func (r *IngressReconciler) emit(obj runtime.Object, etype, reason, msgFmt string, args ...any) {
	if r.Recorder == nil || obj == nil {
		return
	}
	if b := r.events.Load(); b != nil {
		b.add(obj, etype, reason, fmt.Sprintf(msgFmt, args...))
		return
	}
	r.Recorder.Eventf(obj, etype, reason, msgFmt, args...)
}

// eventBuffer holds Events until they are sent, or dropped.
type eventBuffer struct{ evs []bufferedEvent }

type bufferedEvent struct {
	obj                 runtime.Object
	etype, reason, text string
}

func (b *eventBuffer) add(obj runtime.Object, etype, reason, text string) {
	b.evs = append(b.evs, bufferedEvent{obj, etype, reason, text})
}

func (b *eventBuffer) send(rec record.EventRecorder) {
	if rec == nil {
		return
	}
	for _, e := range b.evs {
		rec.Event(e.obj, e.etype, e.reason, e.text)
	}
}

// eventsInto runs f with the Events it emits going to b.
func (r *IngressReconciler) eventsInto(b *eventBuffer, f func()) {
	prev := r.events.Swap(b)
	defer r.events.Store(prev)
	f()
}

// unbuffered runs f with the Events it emits sent at once.
func (r *IngressReconciler) unbuffered(f func()) { r.eventsInto(nil, f) }

// publishStatus writes StatusAddresses onto each served Ingress's
// .status.loadBalancer.ingress (idempotent: only patches on change). An
// Ingress in refused has none of its hosts served, so it shows no address, and
// loses one it had. No-op when StatusAddresses is empty.
func (r *IngressReconciler) publishStatus(ctx context.Context, ings, refused []*networkingv1.Ingress) {
	if len(r.StatusAddresses) == 0 || !r.leader() {
		return
	}
	want := make([]networkingv1.IngressLoadBalancerIngress, 0, len(r.StatusAddresses))
	for _, a := range r.StatusAddresses {
		a = strings.TrimSpace(a)
		if a == "" {
			continue
		}
		if net.ParseIP(a) != nil {
			want = append(want, networkingv1.IngressLoadBalancerIngress{IP: a})
		} else {
			want = append(want, networkingv1.IngressLoadBalancerIngress{Hostname: a})
		}
	}
	logger := ctrl.LoggerFrom(ctx).WithName("ingress")
	set := func(ing *networkingv1.Ingress, want []networkingv1.IngressLoadBalancerIngress) {
		if apiequality.Semantic.DeepEqual(ing.Status.LoadBalancer.Ingress, want) {
			return
		}
		ing.Status.LoadBalancer.Ingress = want
		if err := r.Status().Update(ctx, ing); err != nil {
			logger.Error(err, "publish Ingress status", "ingress", ing.Namespace+"/"+ing.Name)
		}
	}
	for _, ing := range ings {
		set(ing, want)
	}
	for _, ing := range refused {
		set(ing, nil)
	}
}

// backendAddr resolves an Ingress backend to a `host:port` string. The
// `host` portion is the Service's `spec.clusterIP` when
// `ResolveBackendClusterIPs` is set and a ClusterIP is available;
// otherwise it falls back to the in-cluster FQDN
// (`<svc>.<ns>.svc.<ClusterDomain>`). Port-by-name is resolved via a
// Service lookup; port-by-number is used directly.
func (r *IngressReconciler) backendAddr(ctx context.Context, ns string, b networkingv1.IngressBackend) (string, bool) {
	if b.Service == nil {
		return "", false
	}
	fqdn := serviceFQDN(ns, b.Service.Name, r.ClusterDomain)

	// Whether we need a Service lookup at all: any of port-by-name or
	// ResolveBackendClusterIPs forces it. Port-by-number with no
	// resolution required can skip the API hit.
	needLookup := b.Service.Port.Name != "" || r.ResolveBackendClusterIPs
	var svc corev1.Service
	if needLookup {
		if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: b.Service.Name}, &svc); err != nil {
			// Service missing: port-by-name can't be resolved at all;
			// port-by-number can fall back to the FQDN. Either way,
			// no ClusterIP substitution is possible.
			if b.Service.Port.Number != 0 {
				return net.JoinHostPort(fqdn, strconv.Itoa(int(b.Service.Port.Number))), true
			}
			return "", false
		}
	}

	host := fqdn
	if r.ResolveBackendClusterIPs {
		// "None" is the headless-Service sentinel; "" is also possible
		// for ExternalName / not-yet-allocated. In both cases stick
		// with the FQDN — synapse-proxy's in-process DNS cache will
		// take it from there.
		if ip := svc.Spec.ClusterIP; ip != "" && ip != corev1.ClusterIPNone {
			host = ip
		}
	}

	if b.Service.Port.Number != 0 {
		return net.JoinHostPort(host, strconv.Itoa(int(b.Service.Port.Number))), true
	}
	if b.Service.Port.Name != "" {
		for _, sp := range svc.Spec.Ports {
			if sp.Name == b.Service.Port.Name {
				return net.JoinHostPort(host, strconv.Itoa(int(sp.Port))), true
			}
		}
	}
	return "", false
}

// acmeChallengePrefix is the ACME HTTP-01 challenge path prefix.
// cert-manager's solver Ingress uses /.well-known/acme-challenge/<token>.
const acmeChallengePrefix = "/.well-known/acme-challenge"

// writeIfChanged writes ATOMICALLY (tmp file in the same dir +
// rename), so a concurrent synapse read can never observe a torn or
// empty file. Atomic is safe here: synapse's upstreams filewatch
// (synapse-utils filewatch.rs `is_reload_event`) matches
// Modify(Name) alongside Modify(Data)/Create/Remove, so a rename IS
// seen. (The CERT watcher is the one that ignores renames — see
// certTempName in certs.go.) The reload is additionally driven
// explicitly by SIGHUP (see signalReload), which makes the re-read
// deterministic and bypasses the watcher's content-digest gate.
func writeIfChanged(path, content string) (bool, error) {
	if cur, err := os.ReadFile(path); err == nil && string(cur) == content {
		return false, nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return false, err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(content), 0o644); err != nil {
		return false, err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return false, err
	}
	return true, nil
}

// writeConfigMapIfChanged is the central-mode analogue of
// writeIfChanged: the rendered upstreams.yaml goes to the
// `upstreams.yaml` key of `r.UpstreamsOutConfigMap`. Returns
// (changed, error) — false-without-error when the existing value
// already matches the rendered content. The ConfigMap is created if
// missing and labelled so callers (and humans) can identify the
// operator-managed output at a glance.
func (r *IngressReconciler) writeConfigMapIfChanged(ctx context.Context, content string, caFiles, pageFiles map[string]string) (bool, error) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      r.UpstreamsOutConfigMap.Name,
			Namespace: r.UpstreamsOutConfigMap.Namespace,
		},
	}
	var changed bool
	op, err := controllerutil.CreateOrUpdate(ctx, r.Client, cm, func() error {
		if err := r.claimOutput(cm); err != nil {
			return err
		}
		if cm.Labels == nil {
			cm.Labels = map[string]string{}
		}
		cm.Labels[ingressUpstreamsManagedLabel] = "true"
		if cm.Data == nil {
			cm.Data = map[string]string{}
		}
		// The CA files go with the routes in one update, so the pods never
		// see a routes file that names one that is not there. Other keys are
		// not this controller's, and stay.
		want := map[string]string{UpstreamsKey: content}
		for k, v := range caFiles {
			want[k] = v
		}
		for k, v := range pageFiles {
			want[k] = v
		}
		// A page file goes when the pages do, but only from a ConfigMap
		// the proxy controls: the older modes write into one that is
		// shared, and a key of that is not theirs.
		pruned := func(k string) bool {
			return caFileRE.MatchString(k) || (r.OwnerRef != nil && strings.HasPrefix(k, pageKeyPrefix))
		}
		for k, v := range cm.Data {
			if _, ok := want[k]; !ok && !pruned(k) {
				want[k] = v
			}
		}
		if maps.Equal(cm.Data, want) {
			return nil
		}
		cm.Data = want
		changed = true
		return nil
	})
	if err != nil {
		return false, err
	}
	// CreateOrUpdate reports Created/Updated/Unchanged; mirror that
	// into `changed` for the metrics + reload flow upstream.
	switch op {
	case controllerutil.OperationResultCreated:
		changed = true
	case controllerutil.OperationResultUpdated:
		// changed was already set inside the mutate fn
	}
	return changed, nil
}

// claimOutput makes OwnerRef the controller of an output object that is about
// to be created, and refuses one that already exists under another controller
// or none: it is somebody else's, and the routes and private keys do not
// belong in it. A no-op without OwnerRef.
func (r *IngressReconciler) claimOutput(obj client.Object) error {
	if r.OwnerRef == nil {
		return nil
	}
	if obj.GetResourceVersion() == "" {
		obj.SetOwnerReferences([]metav1.OwnerReference{*r.OwnerRef})
		return nil
	}
	if ref := metav1.GetControllerOf(obj); ref == nil || ref.UID != r.OwnerRef.UID {
		return fmt.Errorf("%s/%s already exists and is not controlled by %s %s",
			obj.GetNamespace(), obj.GetName(), r.OwnerRef.Kind, r.OwnerRef.Name)
	}
	return nil
}

// ingressUpstreamsManagedLabel marks a ConfigMap as written by the
// central-mode IngressReconciler. Mirrors `ResolvedOutputLabel` from
// upstreams_resolver.go so the two operator writers are distinguishable.
const ingressUpstreamsManagedLabel = "synapse.gen0sec.com/ingress-upstreams"

func (r *IngressReconciler) SetupWithManager(mgr ctrl.Manager) error {
	// Any Ingress change triggers a full rebuild; a single dummy
	// request key is enough (Reconcile ignores req and lists all).
	enqueueAll := handler.EnqueueRequestsFromMapFunc(func(context.Context, client.Object) []reconcile.Request {
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: "rebuild"}}}
	})
	b := ctrl.NewControllerManagedBy(mgr).
		Named("synapse-ingress").
		Watches(&networkingv1.Ingress{}, enqueueAll).
		Watches(&networkingv1.IngressClass{}, enqueueAll).
		// Backends are DNS-addressed, but a Service add/delete or a
		// named-port change must re-render (named ports are resolved
		// via a Service lookup).
		Watches(&corev1.Service{}, enqueueAll)

	if r.ResolveBackendEndpoints {
		// Gated: on a large cluster the EndpointSlice informer is the
		// biggest object in the process, and the RBAC for it does not exist
		// unless this mode is deliberately enabled.
		b = b.Watches(&discoveryv1.EndpointSlice{}, enqueueAll)
	}
	// Re-project on TLS Secret changes (cert rotation/renewal) and on a
	// change to a CA, without waiting for an unrelated Ingress event. Every
	// mode writes upstreams, and so reads CAs. Filtered to what holds one,
	// to avoid enqueueing for every Secret.
	b = b.Watches(&corev1.Secret{}, enqueueAll, builder.WithPredicates(r.secretPredicate()))
	if r.GatewayAPI {
		b = b.Watches(gwHTTPRoute(), enqueueAll).
			Watches(gwGateway(), enqueueAll).
			Watches(gwGatewayClass(), enqueueAll)
	}
	return b.Complete(r)
}

// ReadyCheck gates readyz on the first successful render so the proxy
// is not advertised as ready before synapse has correct upstreams.
func (r *IngressReconciler) ReadyCheck(*http.Request) error {
	if r.ready.Load() {
		return nil
	}
	return errors.New("initial upstreams render not complete")
}

// renderPrimer is a manager Runnable that performs one render after
// the caches have synced (controller-runtime starts non-cache
// Runnables only post-sync), so readyz flips even on a cluster with
// zero Ingresses and the file is primed before traffic is admitted.
type renderPrimer struct{ r *IngressReconciler }

// NewRenderPrimer wraps an IngressReconciler as a manager Runnable.
func NewRenderPrimer(r *IngressReconciler) ctrlManagerRunnable { return renderPrimer{r: r} }

// ctrlManagerRunnable mirrors sigs.k8s.io/controller-runtime
// manager.Runnable without importing it here.
type ctrlManagerRunnable interface {
	Start(context.Context) error
}

func (p renderPrimer) Start(ctx context.Context) error {
	log := ctrl.LoggerFrom(ctx).WithName("ingress")
	if _, _, _, err := p.r.render(ctx); err != nil {
		// Don't crash the manager; the controller's reconciles retry.
		log.Error(err, "initial render failed (will retry on reconcile)")
		return nil
	}
	log.Info("initial upstreams render complete; ready")
	return nil
}

// LogStartup is a tiny helper so main can announce the mode.
func (r *IngressReconciler) LogStartup(log logr.Logger) {
	log.Info("synapse ingress controller",
		"ingressClass", r.IngressClassName, "out", r.UpstreamsOutPath)
}
