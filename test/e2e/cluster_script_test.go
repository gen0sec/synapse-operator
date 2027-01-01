package e2e

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// fakeDocker stands in for docker. The container exists while the file
// "container" does, and the first FAIL removals are refused.
const fakeDocker = `#!/usr/bin/env bash
state="${FAKE_DOCKER_STATE:?}"
case "$1" in
inspect)
  [ -e "$state/container" ] || { echo "Error: No such object" >&2; exit 1; }
  [ "${2:-}" = --format ] && cat "$state/container"
  exit 0
  ;;
rm)
  echo rm >>"$state/calls"
  if [ "$(wc -l <"$state/calls")" -le "${FAKE_DOCKER_FAIL:-0}" ]; then
    echo "Error response from daemon: could not kill the container" >&2
    exit 1
  fi
  rm -f "$state/container"
  ;;
*)
  echo "unexpected: docker $*" >&2
  exit 2
  ;;
esac
`

// clusterDown runs cluster.sh down against the fake docker. owner is the
// label of the container, and "none" means there is no container.
func clusterDown(t *testing.T, owner, fail string) (code, removals int, left bool, output string) {
	t.Helper()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("no bash")
	}
	state, bin := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte(fakeDocker), 0o755); err != nil {
		t.Fatal(err)
	}
	container := filepath.Join(state, "container")
	if owner != "none" {
		if err := os.WriteFile(container, []byte(owner), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command("bash", "cluster.sh", "down")
	cmd.Env = append(os.Environ(),
		"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
		"FAKE_DOCKER_STATE="+state, "FAKE_DOCKER_FAIL="+fail,
		"E2E_CLUSTER=test-cluster", "E2E_REMOVE_DELAY=0")
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		t.Fatal(err)
	}
	calls, err := os.ReadFile(filepath.Join(state, "calls"))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	_, statErr := os.Stat(container)
	return cmd.ProcessState.ExitCode(), strings.Count(string(calls), "rm"), statErr == nil, string(out)
}

func TestClusterDown(t *testing.T) {
	for _, tc := range []struct {
		name, owner, fail string
		code, removals    int
		left              bool
		output            []string
	}{
		{name: "removed at once", owner: "123", fail: "0", removals: 1},
		{name: "removed at the third try", owner: "123", fail: "2", removals: 3, output: []string{"could not kill the container"}},
		{name: "never removed", owner: "123", fail: "99", code: 1, removals: 3, left: true,
			output: []string{"could not kill the container", "test-cluster is still there"}},
		{name: "no container", owner: "none", fail: "0"},
		{name: "not this suite's", owner: "", fail: "0", left: true, output: []string{"left alone"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, removals, left, output := clusterDown(t, tc.owner, tc.fail)
			if code != tc.code || removals != tc.removals || left != tc.left {
				t.Errorf("exit %d, %d removals, container left: %t; want %d, %d, %t\n%s",
					code, removals, left, tc.code, tc.removals, tc.left, output)
			}
			for _, want := range tc.output {
				if !strings.Contains(output, want) {
					t.Errorf("the output has no %q:\n%s", want, output)
				}
			}
			if len(tc.output) == 0 && output != "" {
				t.Errorf("unexpected output:\n%s", output)
			}
		})
	}
}
