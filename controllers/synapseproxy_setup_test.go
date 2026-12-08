package controllers

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	authorizationv1 "k8s.io/api/authorization/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	synapsev1alpha1 "synapse-operator/api/v1alpha1"
)

// failingReader is a client whose every list fails with err.
func failingReader(t *testing.T, err error) client.Reader {
	t.Helper()
	return fake.NewClientBuilder().WithScheme(proxyTestScheme(t)).WithInterceptorFuncs(interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error { return err },
	}).Build()
}

// An operator that cannot read SynapseProxy resources never starts: the
// manager waits for their cache before it starts anything. So what is missing
// has to be found, and said, before there is a manager.
func TestCheckProxyAccess(t *testing.T) {
	ctx := context.Background()

	t.Run("the role is not bound", func(t *testing.T) {
		// Whoever this is, nothing was ever granted to them.
		cfg := rest.CopyConfig(apiServer(t))
		cfg.Impersonate = rest.ImpersonationConfig{
			UserName: fmt.Sprintf("system:serviceaccount:synapse-os:nobody-%d", rbacTestRuns.Add(1)),
		}
		nobody, err := client.New(cfg, client.Options{Scheme: proxyTestScheme(t)})
		if err != nil {
			t.Fatal(err)
		}
		err = CheckProxyAccess(ctx, nobody, "")
		if err == nil {
			t.Fatal("no error for an operator that may not list SynapseProxy resources")
		}
		for _, want := range []string{"not allowed", "config/proxy-controller"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("the error does not say %q: %v", want, err)
			}
		}
	})

	t.Run("the role is bound", func(t *testing.T) {
		role, _ := loadProxyRole(t)
		own, binding := ownCopy(t, role)
		cfg, _ := operatorHolding(t, rbacAdmin(t), own, binding)
		operator, err := client.New(cfg, client.Options{Scheme: proxyTestScheme(t)})
		if err != nil {
			t.Fatal(err)
		}
		if err := CheckProxyAccess(ctx, operator, ""); err != nil {
			t.Errorf("an operator holding the role is turned away: %v", err)
		}
		if err := CheckProxyAccess(ctx, operator, "some-namespace"); err != nil {
			t.Errorf("an operator holding the role is turned away from one namespace: %v", err)
		}
	})

	t.Run("the CRD is not installed", func(t *testing.T) {
		// The test API server has the CRD. So the kind is given, in this
		// client's eyes only, a group the server has never heard of: what it
		// gets back is what a client gets from a cluster without the CRD.
		absent := schema.GroupVersion{Group: "absent." + synapsev1alpha1.GroupVersion.Group, Version: "v1alpha1"}
		scheme := runtime.NewScheme()
		scheme.AddKnownTypes(absent, &synapsev1alpha1.SynapseProxy{}, &synapsev1alpha1.SynapseProxyList{})
		metav1.AddToGroupVersion(scheme, absent)
		nowhere, err := client.New(apiServer(t), client.Options{Scheme: scheme})
		if err != nil {
			t.Fatal(err)
		}
		err = CheckProxyAccess(ctx, nowhere, "")
		if err == nil {
			t.Fatal("no error without the CRD")
		}
		for _, want := range []string{"CRD is not installed", "config/proxy-controller"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("the error does not say %q: %v", want, err)
			}
		}
	})

	t.Run("anything else is passed on as it is", func(t *testing.T) {
		down := errors.New("connection refused")
		err := CheckProxyAccess(ctx, failingReader(t, down), "")
		if !errors.Is(err, down) {
			t.Fatalf("got %v, want the reader's own error", err)
		}
		if strings.Contains(err.Error(), "config/proxy-controller") {
			t.Errorf("an unreachable API server is blamed on the install: %v", err)
		}
	})
}

func TestCheckJobAccess(t *testing.T) {
	ctx := context.Background()
	admin := rbacAdmin(t)
	as := func(cfg *rest.Config) client.Client {
		c, err := client.New(cfg, client.Options{Scheme: proxyTestScheme(t)})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	role, _ := loadProxyRole(t)

	t.Run("the role as shipped", func(t *testing.T) {
		own, binding := ownCopy(t, role)
		cfg, _ := operatorHolding(t, admin, own, binding)
		for _, ns := range []string{"", "some-namespace"} {
			missing, err := CheckJobAccess(ctx, as(cfg), ns)
			if err != nil || missing != "" {
				t.Errorf("namespace %q: missing %q, err %v; want neither", ns, missing, err)
			}
		}
	})

	t.Run("no rule for Jobs", func(t *testing.T) {
		cfg := rest.CopyConfig(apiServer(t))
		cfg.Impersonate = rest.ImpersonationConfig{UserName: fmt.Sprintf("system:serviceaccount:synapse-os:nobody-%d", rbacTestRuns.Add(1))}
		missing, err := CheckJobAccess(ctx, as(cfg), "")
		if err != nil {
			t.Fatal(err)
		}
		for _, verb := range []string{"list", "watch", "create", "delete", "patch"} {
			if !strings.Contains(missing, verb) {
				t.Errorf("%q does not name %q", missing, verb)
			}
		}
	})

	for _, verb := range []string{"watch", "create", "delete", "patch"} {
		t.Run("only "+verb+" is missing", func(t *testing.T) {
			var verbs []string
			for _, v := range []string{"get", "list", "watch", "create", "delete", "patch"} {
				if v != verb {
					verbs = append(verbs, v)
				}
			}
			name := fmt.Sprintf("jobs-access-%d", rbacTestRuns.Add(1))
			// By hand: operatorHolding insists that get, list and watch go
			// together, which is the point of this role not to.
			cr := roleOf(name, nil)
			cr.Rules = []rbacv1.PolicyRule{{APIGroups: []string{"batch"}, Resources: []string{"jobs"}, Verbs: verbs}}
			binding := bindingOf(name)
			for _, obj := range []client.Object{cr, binding} {
				if err := admin.Create(ctx, obj); err != nil {
					t.Fatal(err)
				}
			}
			user := "system:serviceaccount:synapse-os:" + name
			eventually(t, "the role takes effect", func() string {
				review := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
					User:               user,
					ResourceAttributes: &authorizationv1.ResourceAttributes{Group: "batch", Resource: "jobs", Verb: "list"},
				}}
				if err := admin.Create(ctx, review); err != nil {
					t.Fatal(err)
				}
				if !review.Status.Allowed {
					return user + " may not list jobs yet"
				}
				return ""
			})
			cfg := rest.CopyConfig(apiServer(t))
			cfg.Impersonate = rest.ImpersonationConfig{UserName: user}
			missing, err := CheckJobAccess(ctx, as(cfg), "")
			if err != nil {
				t.Fatal(err)
			}
			if missing != verb {
				t.Errorf("missing is %q, want %q", missing, verb)
			}
		})
	}

	t.Run("anything else is passed on as it is", func(t *testing.T) {
		down := errors.New("connection refused")
		c := fake.NewClientBuilder().WithScheme(proxyTestScheme(t)).WithInterceptorFuncs(interceptor.Funcs{
			Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error { return down },
		}).Build()
		if _, err := CheckJobAccess(ctx, c, ""); !errors.Is(err, down) {
			t.Fatalf("got %v, want the client's own error", err)
		}
	})
}
