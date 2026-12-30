package main

import (
	"bufio"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	"synapse-operator/internal/testenv"

	"github.com/stretchr/testify/require"
)

const mainArgs = "SYNAPSE_TEST_MAIN_ARGS"

// TestMainProcess is main(), run in a process of its own by startProducers.
func TestMainProcess(t *testing.T) {
	args := os.Getenv(mainArgs)
	if args == "" {
		t.Skip("only runs as a child of another test")
	}
	os.Args = append(os.Args[:1], strings.Fields(args)...)
	main()
}

// startProducers runs the operator with flags, against kubeconfig, until it
// exits or logs until.
func startProducers(t *testing.T, kubeconfig, flags, apiKey, until string) (log string, exitErr error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMainProcess$")
	cmd.Env = append(os.Environ(),
		"KUBECONFIG="+kubeconfig,
		"SYNAPSE_API_KEY="+apiKey,
		"SYNAPSE_CLUSTER_ID=",
		mainArgs+"="+flags+" --config-hash-controller=false --download-api-url=http://127.0.0.1:1"+
			" --metrics-bind-address=0 --health-probe-bind-address=0")
	out, err := cmd.StderrPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	var seen strings.Builder
	lines := bufio.NewScanner(out)
	for lines.Scan() {
		seen.WriteString(lines.Text() + "\n")
		if until != "" && strings.Contains(lines.Text(), until) {
			cancel()
			break
		}
	}
	err = cmd.Wait()
	if ctx.Err() == context.DeadlineExceeded {
		t.Fatalf("the operator was still running after 30s:\n%s", seen.String())
	}
	return seen.String(), err
}

// kubeconfigAs writes a kubeconfig that acts as the ServiceAccount
// synapse-os/name.
func kubeconfigAs(t *testing.T, cfg *rest.Config, name string) string {
	t.Helper()
	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, clientcmd.WriteToFile(clientcmdapi.Config{
		Clusters: map[string]*clientcmdapi.Cluster{"test": {Server: cfg.Host, CertificateAuthorityData: cfg.CAData}},
		AuthInfos: map[string]*clientcmdapi.AuthInfo{"test": {
			ClientCertificateData: cfg.CertData, ClientKeyData: cfg.KeyData,
			Impersonate: "system:serviceaccount:synapse-os:" + name,
		}},
		Contexts:       map[string]*clientcmdapi.Context{"test": {Cluster: "test", AuthInfo: "test"}},
		CurrentContext: "test",
	}, kubeconfig))
	return kubeconfig
}

// grantInNamespace gives synapse-os/name what the producers read in namespace
// only, and cluster-wide just the kinds that have no namespace.
func grantInNamespace(t *testing.T, cfg *rest.Config, name, namespace string) {
	t.Helper()
	ctx := context.Background()
	k8s, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	read := []string{"get", "list", "watch"}
	subjects := []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Namespace: "synapse-os", Name: name}}
	meta := metav1.ObjectMeta{Name: name}

	_, err = k8s.CoreV1().Namespaces().Create(ctx,
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}, metav1.CreateOptions{})
	require.NoError(t, err)
	_, err = k8s.RbacV1().Roles(namespace).Create(ctx, &rbacv1.Role{ObjectMeta: meta, Rules: []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"pods", "services", "serviceaccounts"}, Verbs: read},
		{APIGroups: []string{"networking.k8s.io"}, Resources: []string{"ingresses", "networkpolicies"}, Verbs: read},
		{APIGroups: []string{rbacv1.GroupName}, Resources: []string{"roles", "rolebindings"}, Verbs: read},
	}}, metav1.CreateOptions{})
	require.NoError(t, err)
	_, err = k8s.RbacV1().RoleBindings(namespace).Create(ctx, &rbacv1.RoleBinding{ObjectMeta: meta, Subjects: subjects,
		RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name}}, metav1.CreateOptions{})
	require.NoError(t, err)
	_, err = k8s.RbacV1().ClusterRoles().Create(ctx, &rbacv1.ClusterRole{ObjectMeta: meta, Rules: []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"namespaces"}, Verbs: read},
		{APIGroups: []string{rbacv1.GroupName}, Resources: []string{"clusterroles", "clusterrolebindings"}, Verbs: read},
	}}, metav1.CreateOptions{})
	require.NoError(t, err)
	_, err = k8s.RbacV1().ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{ObjectMeta: meta, Subjects: subjects,
		RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: name}}, metav1.CreateOptions{})
	require.NoError(t, err)
}

func TestProducersWithoutTheirRBAC(t *testing.T) {
	cfg, stop, err := testenv.Start()
	require.NoError(t, err)
	t.Cleanup(func() { _ = stop() })
	ungranted := kubeconfigAs(t, cfg, "ungranted")

	t.Run("exits and says what is missing", func(t *testing.T) {
		log, err := startProducers(t, ungranted, "--identity-producer", "key", "")
		require.Error(t, err, log)
		require.Contains(t, log, "ServiceAccount synapse-os/ungranted is not allowed")
		require.Contains(t, log, "list rbac.authorization.k8s.io/clusterroles")
	})

	t.Run("checks the edge producer on its own", func(t *testing.T) {
		log, err := startProducers(t, ungranted, "--edge-producer", "key", "")
		require.Error(t, err, log)
		require.Contains(t, log, "edge producer: list pods")
		require.Contains(t, log, "list networking.k8s.io/networkpolicies")
		require.NotContains(t, log, "identity producer:")
	})

	t.Run("accepts grants in the one namespace it is limited to", func(t *testing.T) {
		grantInNamespace(t, cfg, "scoped", "shop")
		log, _ := startProducers(t, kubeconfigAs(t, cfg, "scoped"),
			"--identity-producer --edge-producer --namespace=shop", "key", "starting manager")
		require.Contains(t, log, "starting manager")
		require.NotContains(t, log, "is not allowed what")
	})

	t.Run("without an API key it reads nothing and runs", func(t *testing.T) {
		log, _ := startProducers(t, ungranted, "--identity-producer", "", "no API key")
		require.Contains(t, log, "no API key")
		require.NotContains(t, log, "is not allowed what")
	})
}
