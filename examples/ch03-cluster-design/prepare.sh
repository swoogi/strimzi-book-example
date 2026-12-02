#!/usr/bin/env bash
set -euo pipefail

quiet() {
  local output_file status
  output_file=$(mktemp)
  if "$@" >"$output_file"; then
    rm -f -- "$output_file"
    return 0
  else
    status=$?
    cat "$output_file" >&2
    rm -f -- "$output_file"
    return "$status"
  fi
}

cd "$(dirname "${BASH_SOURCE[0]}")"
export KUBECONFIG="$PWD/.kubeconfig"
export KIND_EXPERIMENTAL_PROVIDER=docker
cluster=strimzi-ch03-design
context=kind-strimzi-ch03-design
k() { kubectl --context "$context" -n kafka "$@"; }

echo '[1] Checking required tools, Docker connectivity, and existing lab resources.'
for tool in docker kind kubectl mktemp; do
  command -v "$tool" >/dev/null || { echo "Required command not found: $tool" >&2; exit 1; }
done
quiet docker info
clusters=$(kind get clusters)
if printf '%s\n' "$clusters" | grep -Fxq "$cluster"; then
  echo "Cluster $cluster already exists. Review its data and run bash cleanup.sh before retrying." >&2
  exit 1
fi
if [[ -e "$KUBECONFIG" || -L "$KUBECONFIG" ]]; then
  echo 'The lab .kubeconfig already exists. Review it and run bash cleanup.sh before retrying.' >&2
  exit 1
fi

diagnose() {
  echo 'Setup failed. Review the status below and follow the troubleshooting and cleanup steps in README.' >&2
  [[ -f "$KUBECONFIG" ]] || return 0
  k --request-timeout=10s get pods,pvc >&2 || true
  k --request-timeout=10s get events --sort-by=.metadata.creationTimestamp >&2 || true
  k --request-timeout=10s logs deployment/strimzi-cluster-operator --tail=40 >&2 || true
}
trap diagnose ERR

echo "[2] Creating cluster $cluster and waiting for its node (timeout: 180s)."
quiet kind create cluster --name "$cluster" --config kind.yaml \
  --kubeconfig "$KUBECONFIG" --wait 180s
node=$(kubectl --context "$context" get nodes -o jsonpath='{.items[*].metadata.name}')
[[ "$node" == "$cluster-control-plane" ]] || { echo "Unexpected lab node: $node" >&2; exit 1; }
quiet kubectl --context "$context" wait node "$node" --for=condition=Ready --timeout=180s

echo '[3] Creating the kafka namespace and installing Strimzi Cluster Operator (timeout: 300s).'
quiet kubectl --context "$context" create namespace kafka
quiet k create -f ../common/strimzi-1.3.1/operator.yaml
quiet k rollout status deployment/strimzi-cluster-operator --timeout=300s
echo 'Setup complete: kafka namespace and Cluster Operator are ready.'
printf '\nCopy and run these commands in the current terminal:\n'
printf 'export KUBECONFIG=%q\n' "$KUBECONFIG"
printf 'kubectl config use-context %s\n' "$context"
