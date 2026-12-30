package controllers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/go-logr/logr/funcr"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// reviewer answers access reviews: everything is allowed but what denied
// names, as "verb group/resource" or "verb resource" for the core group.
type reviewer struct {
	denied []string
	user   string
	err    error
	asked  []authorizationv1.ResourceAttributes
}

func (r *reviewer) client() client.Client {
	return fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.CreateOption) error {
			switch review := obj.(type) {
			case *authorizationv1.SelfSubjectAccessReview:
				if r.err != nil {
					return r.err
				}
				a := *review.Spec.ResourceAttributes
				r.asked = append(r.asked, a)
				name := a.Verb + " " + a.Resource
				if a.Group != "" {
					name = a.Verb + " " + a.Group + "/" + a.Resource
				}
				review.Status.Allowed = !slices.Contains(r.denied, name)
				return nil
			case *authenticationv1.SelfSubjectReview:
				review.Status.UserInfo.Username = r.user
				return nil
			}
			return fmt.Errorf("unexpected create of %T", obj)
		},
	}).Build()
}

func accessStrings(missing []MissingAccess) []string {
	var out []string
	for _, m := range missing {
		out = append(out, m.String())
	}
	return out
}

func TestCheckProducerAccess_NamesExactlyWhatIsMissing(t *testing.T) {
	r := &reviewer{denied: []string{"list serviceaccounts", "watch rbac.authorization.k8s.io/roles", "list secrets"}}
	missing, err := CheckProducerAccess(context.Background(), r.client(), IdentityProducer, "")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"list serviceaccounts", "watch rbac.authorization.k8s.io/roles"}
	if got := accessStrings(missing); !slices.Equal(got, want) {
		t.Errorf("missing = %q, want %q", got, want)
	}
}

func TestCheckProducerAccess_LimitedToANamespace(t *testing.T) {
	for producer, clusterScoped := range map[Producer][]string{
		IdentityProducer: {"clusterroles", "clusterrolebindings"},
		EdgeProducer:     {"namespaces"},
	} {
		r := &reviewer{}
		if _, err := CheckProducerAccess(context.Background(), r.client(), producer, "shop"); err != nil {
			t.Fatal(err)
		}
		if len(r.asked) == 0 {
			t.Errorf("%s: nothing was asked", producer)
		}
		for _, a := range r.asked {
			want := "shop"
			if slices.Contains(clusterScoped, a.Resource) {
				want = ""
			}
			if a.Namespace != want {
				t.Errorf("%s: %s %s asked in namespace %q, want %q", producer, a.Verb, a.Resource, a.Namespace, want)
			}
		}
	}
}

func TestCheckProducerAccess_AReviewThatFailsIsNotAMissingGrant(t *testing.T) {
	boom := errors.New("no authorization service")
	r := &reviewer{err: boom}
	missing, err := CheckProducerAccess(context.Background(), r.client(), EdgeProducer, "")
	if !errors.Is(err, boom) || len(missing) != 0 {
		t.Errorf("missing = %v, err = %v, want nothing missing and the review's error", missing, err)
	}
}

func TestCheckProducersAccess_Message(t *testing.T) {
	r := &reviewer{
		denied: []string{"list serviceaccounts", "watch rbac.authorization.k8s.io/roles", "watch namespaces"},
		user:   "system:serviceaccount:synapse-os:producers",
	}
	err := CheckProducersAccess(context.Background(), r.client(), funcr.New(func(_, _ string) {}, funcr.Options{}),
		[]Producer{IdentityProducer, EdgeProducer}, "")
	if err == nil {
		t.Fatal("no error for producers that lack grants")
	}
	want := "ServiceAccount synapse-os/producers is not allowed what these producers need: " +
		"identity producer: list serviceaccounts, watch rbac.authorization.k8s.io/roles; " +
		"edge producer: watch namespaces. " +
		"Grant it with config/rbac-producers.yaml, or with the helm-charts synapse-operator chart 3.0.0 or later (or synapse-stack 0.15.0 or later) " +
		"with identityProducer / edgeProducer enabled"
	if err.Error() != want {
		t.Errorf("error = %q\nwant %q", err, want)
	}
}

func TestCheckProducersAccess_WithoutAServiceAccountName(t *testing.T) {
	r := &reviewer{denied: []string{"list pods"}, user: "kubernetes-admin"}
	err := CheckProducersAccess(context.Background(), r.client(), funcr.New(func(_, _ string) {}, funcr.Options{}),
		[]Producer{EdgeProducer}, "")
	if err == nil || !strings.HasPrefix(err.Error(), "the operator's ServiceAccount is not allowed") {
		t.Errorf("error = %v, want it to name the operator's ServiceAccount", err)
	}
}

func TestCheckProducersAccess_AReviewThatFailsIsLoggedAndPasses(t *testing.T) {
	r := &reviewer{err: errors.New("no authorization service")}
	var logged []string
	log := funcr.New(func(_, args string) { logged = append(logged, args) }, funcr.Options{})
	if err := CheckProducersAccess(context.Background(), r.client(), log, []Producer{IdentityProducer}, ""); err != nil {
		t.Errorf("error = %v, want none", err)
	}
	if len(logged) != 1 || !strings.Contains(logged[0], "no authorization service") {
		t.Errorf("logged = %q, want the review's error once", logged)
	}
}

// The role a chart from before operator 0.4.0 gave the producers.
func oldProducerGrants() []grant {
	return []grant{
		{"", "pods", readGrant},
		{"", "namespaces", readGrant},
		{"", "services", readGrant},
		{"networking.k8s.io", "networkpolicies", readGrant},
		{"networking.k8s.io", "ingresses", readGrant},
	}
}

func producersHolding(t *testing.T, role *rbacv1.ClusterRole, binding *rbacv1.ClusterRoleBinding) client.Client {
	t.Helper()
	cfg, _ := operatorHolding(t, rbacAdmin(t), role, binding)
	c, err := client.New(cfg, client.Options{Scheme: proxyTestScheme(t)})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestProducersRole_TheOldGrantsLackWhatIdentityNowReads(t *testing.T) {
	ctx := context.Background()
	name := fmt.Sprintf("producers-old-%d", rbacTestRuns.Add(1))
	c := producersHolding(t, roleOf(name, oldProducerGrants()), bindingOf(name))

	missing, err := CheckProducerAccess(ctx, c, IdentityProducer, "")
	if err != nil {
		t.Fatal(err)
	}
	var want []string
	for _, res := range []string{
		"serviceaccounts",
		"rbac.authorization.k8s.io/roles",
		"rbac.authorization.k8s.io/rolebindings",
		"rbac.authorization.k8s.io/clusterroles",
		"rbac.authorization.k8s.io/clusterrolebindings",
	} {
		want = append(want, "list "+res, "watch "+res)
	}
	got := accessStrings(missing)
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("identity: missing = %q, want %q", got, want)
	}

	if missing, err = CheckProducerAccess(ctx, c, EdgeProducer, ""); err != nil || len(missing) != 0 {
		t.Errorf("edge: missing = %v, err = %v, want nothing", missing, err)
	}

	err = CheckProducersAccess(ctx, c, funcr.New(func(_, _ string) {}, funcr.Options{}), []Producer{IdentityProducer}, "")
	if err == nil || !strings.HasPrefix(err.Error(), "ServiceAccount synapse-os/"+name+" ") {
		t.Errorf("error = %v, want it to name ServiceAccount synapse-os/%s", err, name)
	}
}

func producersRole(t *testing.T) *rbacv1.ClusterRole {
	t.Helper()
	role := &rbacv1.ClusterRole{}
	if err := json.Unmarshal(readManifest(t, "../config/rbac-producers.yaml")["ClusterRole"], role); err != nil {
		t.Fatal(err)
	}
	return role
}

func TestProducersRole_IsEnoughForBothProducers(t *testing.T) {
	own, binding := ownCopy(t, producersRole(t))
	c := producersHolding(t, own, binding)
	for _, producer := range []Producer{IdentityProducer, EdgeProducer} {
		missing, err := CheckProducerAccess(context.Background(), c, producer, "")
		if err != nil || len(missing) != 0 {
			t.Errorf("%s: missing = %v, err = %v, want nothing", producer, missing, err)
		}
	}
}

// The tables and the manifest say the same: a resource a producer is checked
// for is one the role lets it read, and the role grants no other.
func TestProducersRole_MatchesTheTables(t *testing.T) {
	granted := grantsOf(t, producersRole(t))
	var checked []grant
	for _, resources := range producerResources {
		for _, res := range resources {
			if g := (grant{res.group, res.resource, readGrant}); !slices.Contains(checked, g) {
				checked = append(checked, g)
			}
		}
	}
	order := func(a, b grant) int { return strings.Compare(a.String(), b.String()) }
	slices.SortFunc(granted, order)
	slices.SortFunc(checked, order)
	if !slices.Equal(granted, checked) {
		t.Errorf("config/rbac-producers.yaml grants %v\nthe tables check %v", granted, checked)
	}
}

func TestCheckProducerAccess_AsksAboutWhatTheProducerReads(t *testing.T) {
	const rbac = "rbac.authorization.k8s.io/"
	for producer, resources := range map[Producer][]string{
		IdentityProducer: {"pods", "services", "networking.k8s.io/ingresses", "serviceaccounts",
			rbac + "roles", rbac + "rolebindings", rbac + "clusterroles", rbac + "clusterrolebindings"},
		EdgeProducer: {"pods", "namespaces", "networking.k8s.io/networkpolicies"},
	} {
		r := &reviewer{}
		if _, err := CheckProducerAccess(context.Background(), r.client(), producer, ""); err != nil {
			t.Fatal(err)
		}
		var got, want []string
		for _, a := range r.asked {
			got = append(got, accessStrings([]MissingAccess{{a.Verb, a.Group, a.Resource}})...)
		}
		for _, res := range resources {
			want = append(want, "list "+res, "watch "+res)
		}
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("%s asks %q, want %q", producer, got, want)
		}
	}
}
