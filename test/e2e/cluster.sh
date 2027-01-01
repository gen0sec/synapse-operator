#!/usr/bin/env bash
# The cluster the end-to-end test runs on: one k3s server in a container.
#
#   cluster.sh up FILE         start it and write its kubeconfig to FILE,
#                              which must not exist yet
#   cluster.sh load IMAGE...   copy images from the local Docker into it
#   cluster.sh port PORT       print the host address PORT is published at
#   cluster.sh down            remove it, and everything in it, if this
#                              suite started it; fails if it is still
#                              there after three tries
#
# E2E_CLUSTER names the container; synapse-operator-e2e unless it is set.
# Every container this script starts carries the label below, with the pid of
# the run that started it. A run that was killed without a chance to clean up
# (SIGKILL, a cancelled CI job) leaves its container behind; the next up
# removes it when it has the label, the same name, and an owner that is gone.
# A container without the label, or with a live owner, is never touched.
# The kubeconfig kubectl uses by default is neither read nor written.
set -euo pipefail

name="${E2E_CLUSTER:-synapse-operator-e2e}"
k3s_image="${E2E_K3S_IMAGE:-rancher/k3s:v1.37.1-k3s1}"

label="synapse-operator-e2e.owner"
# The process that runs this script: run.sh, which outlives it.
me=$PPID

# owner prints the pid in the label of container $1, and nothing when the
# container has none or does not exist.
owner() {
  docker inspect --format "{{index .Config.Labels \"$label\"}}" "$1" 2>/dev/null || true
}

# port prints the host address a port of the cluster is published at.
port() {
  docker port "$name" "$1/tcp" | head -n 1
}

# remove deletes the container. A busy Docker can refuse at first, so it tries
# three times, and says so when the container is still there.
remove() {
  local try
  for try in 1 2 3; do
    if docker rm --force --volumes "$name" >/dev/null; then
      return 0
    fi
    [ "$try" -eq 3 ] || sleep "${E2E_REMOVE_DELAY:-5}"
  done
  echo "the container $name is still there; docker rm --force --volumes $name removes it" >&2
  return 1
}

# A start that fails removes the container again, whether docker run itself
# failed after creating it or a later step did. Only one that carries this
# run's label is removed: one that was already there is never touched.
abandon() {
  status=$?
  if [ "$status" -ne 0 ] && [ "$(owner "$name")" = "$me" ]; then
    docker logs --tail 40 "$name" >&2 || true
    remove || true
  fi
  exit "$status"
}

up() {
  local kubeconfig="${1:?cluster.sh up FILE: name the file to write the kubeconfig to}"
  if [ -e "$kubeconfig" ]; then
    echo "$kubeconfig exists already, and would be overwritten" >&2
    exit 1
  fi
  if docker inspect "$name" >/dev/null 2>&1; then
    local pid
    pid="$(owner "$name")"
    if [[ "$pid" =~ ^[0-9]+$ ]] && ! kill -0 "$pid" 2>/dev/null; then
      echo "removing $name, left by a run (pid $pid) that is gone" >&2
      docker rm --force --volumes "$name" >/dev/null
    elif [ -n "$pid" ]; then
      echo "a container named $name exists already, and run $pid is still alive" >&2
      exit 1
    else
      echo "a container named $name exists already, and it is not this suite's (no $label label); remove it yourself or set E2E_CLUSTER" >&2
      exit 1
    fi
  fi
  trap abandon EXIT
  # Published on loopback only, on ports Docker picks: 6443 is the API
  # server, 80 and 443 are where k3s puts a LoadBalancer Service.
  docker run --detach --name "$name" --hostname "$name" --privileged \
    --label "$label=$me" \
    --tmpfs /run --tmpfs /var/run \
    --publish 127.0.0.1::6443 --publish 127.0.0.1::80 --publish 127.0.0.1::443 \
    "$k3s_image" server \
    --disable=traefik --disable=metrics-server --tls-san=127.0.0.1 >/dev/null

  # SECONDS, not a count of tries: a try can itself take seconds.
  local deadline=$((SECONDS + 120))
  until docker exec "$name" test -s /etc/rancher/k3s/k3s.yaml 2>/dev/null; do
    if [ "$SECONDS" -ge "$deadline" ]; then
      echo "k3s did not write its kubeconfig within two minutes:" >&2
      exit 1
    fi
    sleep 1
  done
  mkdir -p "$(dirname "$kubeconfig")"
  docker exec "$name" cat /etc/rancher/k3s/k3s.yaml |
    sed "s#https://127.0.0.1:6443#https://$(port 6443)#" >"$kubeconfig"
  chmod 600 "$kubeconfig"

  # The node registers a moment after the API server answers, and pods can
  # only be created once the namespace has its default ServiceAccount.
  deadline=$((SECONDS + 180))
  until kubectl --kubeconfig "$kubeconfig" get serviceaccount default >/dev/null 2>&1 &&
    kubectl --kubeconfig "$kubeconfig" wait --for=condition=Ready node --all --timeout=5s >/dev/null 2>&1; do
    if [ "$SECONDS" -ge "$deadline" ]; then
      echo "the k3s node did not become ready within three minutes:" >&2
      rm -f "$kubeconfig"
      exit 1
    fi
    sleep 1
  done
}

case "${1:-}" in
up)
  up "${2:-}"
  ;;
load)
  shift
  docker save "$@" | docker exec --interactive "$name" ctr --namespace k8s.io images import - >/dev/null
  ;;
port)
  port "${2:?cluster.sh port PORT}"
  ;;
down)
  if [ -n "$(owner "$name")" ]; then
    remove
  elif docker inspect "$name" >/dev/null 2>&1; then
    echo "$name has no $label label, so it is not this suite's; left alone" >&2
  fi
  ;;
*)
  sed -n '2,12p' "$0" >&2
  exit 2
  ;;
esac
