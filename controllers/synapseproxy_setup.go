package controllers

import (
	"context"
	"fmt"
	"strings"

	authorizationv1 "k8s.io/api/authorization/v1"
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
