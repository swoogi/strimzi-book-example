#!/usr/bin/env bash
set -Eeuo pipefail
# The caller sets LAB_DIR and CLUSTER before sourcing this file.
COMMON_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
case "$LAB_DIR" in
  */archive/legacy/examples/*) STRIMZI_OPERATOR_MANIFEST="$COMMON_DIR/strimzi-1.2.0/operator.yaml" ;;
  *) STRIMZI_OPERATOR_MANIFEST="$COMMON_DIR/strimzi-1.3.1/operator.yaml" ;;
esac
cd "$LAB_DIR"
export KUBECONFIG="$LAB_DIR/.kubeconfig"
export KIND_EXPERIMENTAL_PROVIDER=docker
context="kind-$CLUSTER"
k() { kubectl --context "$context" -n kafka "$@"; }
require_target() {
  [[ -f "$KUBECONFIG" && ! -L "$KUBECONFIG" ]] || { echo 'Missing regular lab kubeconfig.' >&2; exit 1; }
  local nodes
  nodes=$(kubectl --context "$context" --request-timeout=10s get nodes -o jsonpath='{.items[*].metadata.name}')
  [[ "$nodes" == "$CLUSTER-control-plane" ]] || { echo "Unexpected lab nodes: $nodes" >&2; exit 1; }
}
failed() {
  local status=$?
  echo "Setup failed or was interrupted (status $status). Partial resources may remain." >&2
  echo 'Review README, diagnose the failure, then run bash cleanup.sh before a fresh setup.' >&2
  if [[ -f "$KUBECONFIG" ]]; then
    k --request-timeout=10s get pods,pvc >&2 || true
    k --request-timeout=10s get events --sort-by=.metadata.creationTimestamp >&2 || true
  fi
}
prepare_operator() {
  for tool in docker kind kubectl; do
    command -v "$tool" >/dev/null || { echo "Required command not found: $tool" >&2; exit 1; }
  done
  docker info >/dev/null
  local clusters
  clusters=$(kind get clusters)
  if printf '%s\n' "$clusters" | grep -Fxq "$CLUSTER" || [[ -e "$KUBECONFIG" || -L "$KUBECONFIG" ]]; then
    echo 'Existing lab cluster or kubeconfig. Review its data and use cleanup.sh first.' >&2; exit 1
  fi
  trap failed ERR
  trap 'echo "Setup interrupted. Partial resources may remain; review README and run bash cleanup.sh." >&2; exit 130' INT
  trap 'echo "Setup terminated. Partial resources may remain; review README and run bash cleanup.sh." >&2; exit 143' TERM
  echo "Creating $CLUSTER (timeout 180s)."
  kind create cluster --name "$CLUSTER" --config kind.yaml --kubeconfig "$KUBECONFIG" --wait 180s
  require_target
  k create namespace kafka
  echo 'Installing Strimzi; waiting up to 300s.'
  k create -f "$STRIMZI_OPERATOR_MANIFEST" > /dev/null
  k rollout status deployment/strimzi-cluster-operator --timeout=300s
}
prepare_kafka() {
  echo 'Creating Kafka; waiting up to 600s.'
  k apply -f manifests/controllers.yaml -f manifests/brokers.yaml -f manifests/kafka.yaml
  k wait kafka/commerce-kafka --for=condition=Ready --timeout=600s
  k apply -f manifests/client.yaml
  k wait pod/kafka-client --for=condition=Ready --timeout=180s
}
finish_setup() {
  echo 'Setup complete. Continue with the chapter commands.'
  printf 'export KUBECONFIG=%q\n' "$KUBECONFIG"
  printf 'kubectl config use-context %s\n' "$context"
}
