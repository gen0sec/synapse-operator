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

// startProducers runs the operator with the identity producer, as a
// ServiceAccount nothing was granted to, until it exits or logs until.
func startProducers(t *testing.T, kubeconfig, apiKey, until string) (log string, exitErr error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMainProcess$")
	cmd.Env = append(os.Environ(),
		"KUBECONFIG="+kubeconfig,
		"SYNAPSE_API_KEY="+apiKey,
		"SYNAPSE_CLUSTER_ID=",
		mainArgs+"=--identity-producer --config-hash-controller=false --download-api-url=http://127.0.0.1:1"+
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

func TestProducersWithoutTheirRBAC(t *testing.T) {
	cfg, stop, err := testenv.Start()
	require.NoError(t, err)
	t.Cleanup(func() { _ = stop() })

	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, clientcmd.WriteToFile(clientcmdapi.Config{
		Clusters: map[string]*clientcmdapi.Cluster{"test": {Server: cfg.Host, CertificateAuthorityData: cfg.CAData}},
		AuthInfos: map[string]*clientcmdapi.AuthInfo{"test": {
			ClientCertificateData: cfg.CertData, ClientKeyData: cfg.KeyData,
			Impersonate: "system:serviceaccount:synapse-os:ungranted",
		}},
		Contexts:       map[string]*clientcmdapi.Context{"test": {Cluster: "test", AuthInfo: "test"}},
		CurrentContext: "test",
	}, kubeconfig))

	t.Run("exits and says what is missing", func(t *testing.T) {
		log, err := startProducers(t, kubeconfig, "key", "")
		require.Error(t, err, log)
		require.Contains(t, log, "ServiceAccount synapse-os/ungranted is not allowed")
		require.Contains(t, log, "list rbac.authorization.k8s.io/clusterroles")
	})

	t.Run("without an API key it reads nothing and runs", func(t *testing.T) {
		log, _ := startProducers(t, kubeconfig, "", "no API key")
		require.Contains(t, log, "no API key")
		require.NotContains(t, log, "is not allowed what")
	})
}
