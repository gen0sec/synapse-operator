//go:build e2e

package e2e

import (
	"fmt"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Producers with a key, on a chart too old to grant what the identity producer
// reads, stop and name what is missing, instead of staying ready and uploading
// nothing. With config/rbac-producers.yaml granted again they run.
func TestProducersStopWithoutTheirRBAC(t *testing.T) {
	c := newCluster(t)
	cfg, err := clientcmd.BuildConfigFromFlags("", env(t, "E2E_KUBECONFIG"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.Timeout = 30 * time.Second
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}

	producers := client.ObjectKey{Namespace: operatorNamespace, Name: producersDeployment}
	role := client.ObjectKey{Name: producersDeployment}
	var d appsv1.Deployment
	if err := c.k8s.Get(c.ctx, producers, &d); err != nil {
		t.Fatal(err)
	}
	args := append([]string(nil), d.Spec.Template.Spec.Containers[0].Args...)
	var cr rbacv1.ClusterRole
	if err := c.k8s.Get(c.ctx, role, &cr); err != nil {
		t.Fatal(err)
	}
	rules := cr.Rules

	podsOf := func() ([]corev1.Pod, error) {
		var pods corev1.PodList
		err := c.k8s.List(c.ctx, &pods, client.InNamespace(operatorNamespace), client.MatchingLabels{
			"app.kubernetes.io/name": "synapse-operator", "app.kubernetes.io/component": "producers",
		})
		return pods.Items, err
	}
	// One pod, so that no test after this one sees a pod of this one.
	onePod := func() {
		t.Helper()
		c.producersAvailable(t, producers)
		eventually(t, soon, "the earlier producers' pods are gone", func() string {
			pods, err := podsOf()
			if err != nil {
				return err.Error()
			}
			if len(pods) != 1 {
				return fmt.Sprintf("%d pods", len(pods))
			}
			return ""
		})
	}
	t.Cleanup(func() {
		c.setClusterRoleRules(t, role, rules)
		_ = c.k8s.Delete(c.ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: operatorNamespace, Name: apiKeySecret}})
		c.setProducerArgs(t, producers, args)
		onePod()
	})

	// The producers' rules of a chart from before the identity producer read
	// ServiceAccounts and RBAC objects.
	read := []string{"get", "list", "watch"}
	c.setClusterRoleRules(t, role, []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"pods", "namespaces", "services"}, Verbs: read},
		{APIGroups: []string{"networking.k8s.io"}, Resources: []string{"networkpolicies", "ingresses"}, Verbs: read},
	})
	c.create(t, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: operatorNamespace, Name: apiKeySecret},
		StringData: map[string]string{"api-key": "e2e-key"},
	})
	// A name that never resolves: nothing leaves the cluster. The change also
	// makes a new pod, which reads the key.
	local := make([]string, 0, len(args))
	for _, a := range args {
		if strings.HasPrefix(a, "--download-api-url=") {
			a = "--download-api-url=http://download-api.invalid"
		}
		local = append(local, a)
	}
	c.setProducerArgs(t, producers, local)

	var log string
	eventually(t, soon, "the producers exit and say why", func() string {
		pods, err := podsOf()
		if err != nil {
			return err.Error()
		}
		for _, pod := range pods {
			for _, st := range pod.Status.ContainerStatuses {
				end := st.State.Terminated
				if end == nil {
					end = st.LastTerminationState.Terminated
				}
				if end == nil || end.ExitCode != 1 {
					continue
				}
				// Running again, its own log is the next try's.
				raw, err := cs.CoreV1().Pods(operatorNamespace).GetLogs(pod.Name, &corev1.PodLogOptions{
					Previous: st.State.Running != nil,
				}).DoRaw(c.ctx)
				if err != nil {
					return err.Error()
				}
				log = string(raw)
				if !strings.Contains(log, "producers cannot run") {
					return pod.Name + " exited with 1 for another reason:\n" + log
				}
				return ""
			}
		}
		return fmt.Sprintf("none of %d pods has exited with 1", len(pods))
	})

	want := []string{"ServiceAccount " + operatorNamespace + "/" + producersDeployment, "identity producer: "}
	for _, resource := range []string{
		"serviceaccounts",
		"rbac.authorization.k8s.io/roles", "rbac.authorization.k8s.io/rolebindings",
		"rbac.authorization.k8s.io/clusterroles", "rbac.authorization.k8s.io/clusterrolebindings",
	} {
		want = append(want, "list "+resource, "watch "+resource)
	}
	for _, w := range want {
		if !strings.Contains(log, w) {
			t.Errorf("the log does not name %q:\n%s", w, log)
		}
	}
	// What the old chart does grant is not asked for.
	for _, w := range []string{"edge producer: ", "list pods", "list services", "list networking.k8s.io/ingresses"} {
		if strings.Contains(log, w) {
			t.Errorf("the log names %q, which is not missing:\n%s", w, log)
		}
	}

	// The control: the same key, and the rules of config/rbac-producers.yaml.
	c.setClusterRoleRules(t, role, rules)
	// New pods, so that the back-off of the old one is not waited for.
	if err := c.k8s.DeleteAllOf(c.ctx, &corev1.Pod{}, client.InNamespace(operatorNamespace),
		client.MatchingLabels{"app.kubernetes.io/component": "producers"}); err != nil {
		t.Fatal(err)
	}
	// Ready comes from the manager, which starts after the check.
	onePod()
	pods, err := podsOf()
	if err != nil || len(pods) != 1 {
		t.Fatalf("the producers' pods: %d, %v", len(pods), err)
	}
	for _, st := range pods[0].Status.ContainerStatuses {
		if st.RestartCount != 0 {
			t.Errorf("with the rules granted, %s restarted %d times", pods[0].Name, st.RestartCount)
		}
	}
}

func (c *cluster) setClusterRoleRules(t *testing.T, key client.ObjectKey, rules []rbacv1.PolicyRule) {
	t.Helper()
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var cr rbacv1.ClusterRole
		if err := c.k8s.Get(c.ctx, key, &cr); err != nil {
			return err
		}
		cr.Rules = rules
		return c.k8s.Update(c.ctx, &cr)
	})
	if err != nil {
		t.Errorf("set the rules of %s: %v", key.Name, err)
	}
}
