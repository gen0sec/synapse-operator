package controllers

import (
	"context"
	"fmt"
	"strings"

	"github.com/go-logr/logr"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// proxyInstall is where what CheckProxyAccess finds missing comes from.
const proxyInstall = "config/proxy-controller"

// SetupProxyControllers registers the two controllers that run SynapseProxy
// resources: the one that renders each proxy's routes and certificates, and
// the one that runs the proxy itself.
//
// namespace is the one the operator is limited to, or empty.
func SetupProxyControllers(ctx context.Context, mgr ctrl.Manager, clusterDomain, namespace, jobsMissing string) error {
	// Looked at once, here. CRDs installed later are found when the operator
	// next starts.
	gatewayAPI, err := GatewayAPIServed(mgr.GetRESTMapper())
	switch {
	case err != nil:
		return fmt.Errorf("whether the Gateway API is installed: %w", err)
	case !gatewayAPI:
		mgr.GetLogger().Info("Gateway API is not installed: only Ingresses are served; restart the operator once its CRDs are there")
	default:
		// Having the CRDs is not asking for them: many clusters come with
		// them. An operator whose role predates this one must go on serving
		// its Ingresses, and say what it is missing.
		err := CheckGatewayAccess(ctx, mgr.GetAPIReader(), namespace)
		switch {
		case err == nil:
			mgr.GetLogger().Info("Gateway API is installed: Gateways of a class that names a SynapseProxy are served")
		case apierrors.IsForbidden(err):
			gatewayAPI = false
			mgr.GetLogger().Error(err, "Gateway API is installed, but the operator is not allowed to read it: Gateways are NOT served, Ingresses are. The role that allows it is in "+proxyInstall)
		default:
			return fmt.Errorf("whether the Gateway API can be read: %w", err)
		}
	}
	routes := &SynapseRouteReconciler{
		Client:        mgr.GetClient(),
		ClusterDomain: clusterDomain,
		Recorder:      mgr.GetEventRecorderFor("synapse-proxy-routes"),
		GatewayAPI:    gatewayAPI,
		Namespace:     namespace,
		Reader:        mgr.GetAPIReader(),
		Checker:       &jobChecker{Client: mgr.GetClient(), Reader: mgr.GetAPIReader()},
	}
	if jobsMissing != "" {
		routes.Checker = noJobsChecker{Missing: jobsMissing, Install: proxyInstall}
		routes.NoJobs = true
	}
	if err := routes.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("route controller: %w", err)
	}
	if jobsMissing != "" {
		mgr.GetLogger().Info("the operator may not use Jobs: configurations are not checked before they are applied (policy Required holds them). The role that allows it is in "+proxyInstall, "missing", jobsMissing)
	}
	proxies := newProxyReconciler(mgr, jobsMissing)
	if err := proxies.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("proxy controller: %w", err)
	}
	return nil
}

// newProxyReconciler is the proxy controller as the operator runs it, with
// the configuration check on.
func newProxyReconciler(mgr ctrl.Manager, jobsMissing string) *SynapseProxyReconciler {
	r := &SynapseProxyReconciler{
		Client:     mgr.GetClient(),
		Recorder:   mgr.GetEventRecorderFor("synapse-proxy"),
		RuleReader: mgr.GetAPIReader(),
		Checker:    &jobChecker{Client: mgr.GetClient(), Reader: mgr.GetAPIReader()},
	}
	if jobsMissing != "" {
		r.Checker = noJobsChecker{Missing: jobsMissing, Install: proxyInstall}
		r.NoJobs = true
	}
	return r
}

// CheckProxyAccess says why the SynapseProxy controllers cannot run as
// whoever c acts as, or returns nil. It is for use before there is a manager:
// the proxy controller indexes SynapseProxy resources, and a manager waits
// for the cache of an indexed kind before it starts anything. One that cannot
// read them starts no controller at all, and reports nothing but a failing
// watch in its log.
//
// Only that one read is checked. A controller that is refused anything else
// stops the manager with an error when its own cache does not fill.
func CheckProxyAccess(ctx context.Context, c client.Reader, namespace string) error {
	var proxies synapsev1alpha1.SynapseProxyList
	err := c.List(ctx, &proxies, client.InNamespace(namespace), client.Limit(1))
	switch {
	case err == nil:
		return nil
	case meta.IsNoMatchError(err):
		return fmt.Errorf("the SynapseProxy CRD is not installed; it is part of %s: %w", proxyInstall, err)
	case apierrors.IsForbidden(err):
		return fmt.Errorf("not allowed to read SynapseProxy resources; the role that allows it is in %s: %w", proxyInstall, err)
	}
	return err
}

// noJobsChecker stands in for the Job checker when the operator may not use
// Jobs. It runs nothing: the policy decides what a configuration that was not
// checked does.
type noJobsChecker struct {
	// Missing is the verbs on Jobs the operator is refused, and Install is
	// where the role that grants them is.
	Missing, Install string
}

func (c noJobsChecker) Check(context.Context, checkInput) (checkResult, error) {
	return checkResult{State: checkNotRun, Message: fmt.Sprintf(
		"the operator is not allowed to %s jobs, so nothing runs the check; the role that allows it is in %s, then restart the operator", c.Missing, c.Install)}, nil
}

// CheckJobAccess names the verbs on Jobs (list, watch, create, delete, patch)
// the operator is refused, joined by ", ", or returns "". The configuration
// check needs all of them: a controller that watches Jobs stops the manager
// when it cannot list them.
func CheckJobAccess(ctx context.Context, c client.Client, namespace string) (string, error) {
	var missing []string
	for _, verb := range []string{"list", "watch", "create", "delete", "patch"} {
		review := &authorizationv1.SelfSubjectAccessReview{
			Spec: authorizationv1.SelfSubjectAccessReviewSpec{
				ResourceAttributes: &authorizationv1.ResourceAttributes{
					Namespace: namespace, Group: "batch", Resource: "jobs", Verb: verb,
				},
			},
		}
		if err := c.Create(ctx, review); err != nil {
			return "", fmt.Errorf("whether the operator may %s Jobs: %w", verb, err)
		}
		if !review.Status.Allowed {
			missing = append(missing, verb)
		}
	}
	return strings.Join(missing, ", "), nil
}

// Producer is one of the east-west producers.
type Producer string

const (
	IdentityProducer Producer = "identity"
	EdgeProducer     Producer = "edge"
)

// producersInstall is where what CheckProducersAccess finds missing comes from.
const producersInstall = "config/rbac-producers.yaml, or with the helm-charts synapse-operator chart 3.0.0 or later (or synapse-stack 0.15.0 or later) " +
	"with identityProducer / edgeProducer enabled"

type producerResource struct {
	group, resource string
	clusterScoped   bool
}

// What each producer lists and watches. config/rbac-producers.yaml grants the
// same.
var producerResources = map[Producer][]producerResource{
	IdentityProducer: {
		{resource: "pods"},
		{resource: "services"},
		{group: "networking.k8s.io", resource: "ingresses"},
		{resource: "serviceaccounts"},
		{group: rbacv1.GroupName, resource: "roles"},
		{group: rbacv1.GroupName, resource: "rolebindings"},
		{group: rbacv1.GroupName, resource: "clusterroles", clusterScoped: true},
		{group: rbacv1.GroupName, resource: "clusterrolebindings", clusterScoped: true},
	},
	EdgeProducer: {
		{resource: "pods"},
		{resource: "namespaces", clusterScoped: true},
		{group: "networking.k8s.io", resource: "networkpolicies"},
	},
}

// MissingAccess is a verb on a resource the operator is refused.
type MissingAccess struct{ Verb, Group, Resource string }

func (m MissingAccess) String() string {
	if m.Group == "" {
		return m.Verb + " " + m.Resource
	}
	return m.Verb + " " + m.Group + "/" + m.Resource
}

// CheckProducerAccess names what a producer lists and watches and the operator
// may not. namespace is the one the operator is limited to, or empty. An error
// means the question could not be asked, not that a grant is missing.
func CheckProducerAccess(ctx context.Context, c client.Client, producer Producer, namespace string) ([]MissingAccess, error) {
	var missing []MissingAccess
	for _, res := range producerResources[producer] {
		for _, verb := range []string{"list", "watch"} {
			in := namespace
			if res.clusterScoped {
				in = ""
			}
			review := &authorizationv1.SelfSubjectAccessReview{
				Spec: authorizationv1.SelfSubjectAccessReviewSpec{
					ResourceAttributes: &authorizationv1.ResourceAttributes{
						Namespace: in, Group: res.group, Resource: res.resource, Verb: verb,
					},
				},
			}
			m := MissingAccess{verb, res.group, res.resource}
			if err := c.Create(ctx, review); err != nil {
				return nil, fmt.Errorf("whether the operator may %s: %w", m, err)
			}
			if !review.Status.Allowed {
				missing = append(missing, m)
			}
		}
	}
	return missing, nil
}

// CheckProducersAccess says why the producers cannot run, or returns nil. It
// is for use before there is a manager: a producer that may not list a kind
// waits for its cache forever, uploads nothing and stays ready. A review that
// fails is logged and proves nothing.
func CheckProducersAccess(ctx context.Context, c client.Client, log logr.Logger, producers []Producer, namespace string) error {
	var refused []string
	for _, producer := range producers {
		missing, err := CheckProducerAccess(ctx, c, producer, namespace)
		if err != nil {
			log.Error(err, "cannot check the access of a producer", "producer", producer)
			continue
		}
		if len(missing) == 0 {
			continue
		}
		names := make([]string, len(missing))
		for i, m := range missing {
			names[i] = m.String()
		}
		refused = append(refused, fmt.Sprintf("%s producer: %s", producer, strings.Join(names, ", ")))
	}
	if len(refused) == 0 {
		return nil
	}
	return fmt.Errorf("%s is not allowed what these producers need: %s. Grant it with %s",
		operatorAccount(ctx, c), strings.Join(refused, "; "), producersInstall)
}

// operatorAccount names the ServiceAccount c acts as, as far as the API server
// says.
func operatorAccount(ctx context.Context, c client.Client) string {
	review := &authenticationv1.SelfSubjectReview{}
	if err := c.Create(ctx, review); err == nil {
		if name, ok := strings.CutPrefix(review.Status.UserInfo.Username, "system:serviceaccount:"); ok {
			return "ServiceAccount " + strings.Replace(name, ":", "/", 1)
		}
	}
	return "the operator's ServiceAccount"
}
