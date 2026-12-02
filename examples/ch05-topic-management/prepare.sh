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
source ./env.sh
export KIND_EXPERIMENTAL_PROVIDER=docker

echo '[1] Checking required tools, Docker connectivity, and existing lab resources.'
for tool in docker kind kubectl mktemp; do
  command -v "$tool" >/dev/null || {
    echo "Required command not found: $tool" >&2
    exit 1
  }
done
quiet docker info
clusters=$(kind get clusters)
if printf '%s\n' "$clusters" | grep -Fxq "$CLUSTER"; then
  echo "Cluster $CLUSTER already exists. Review it and run bash cleanup.sh before retrying." >&2
  exit 1
fi
if [[ -e "$KUBECONFIG" || -L "$KUBECONFIG" ]]; then
  echo 'The lab .kubeconfig already exists. Review it and run bash cleanup.sh before retrying.' >&2
  exit 1
fi

diagnose() {
  echo 'Setup failed. Review the status below, then use README troubleshooting and cleanup steps.' >&2
  if [[ -f "$KUBECONFIG" && ! -L "$KUBECONFIG" ]]; then
    k --request-timeout=10s get pods,pvc >&2 || true
    k --request-timeout=10s get events --sort-by=.metadata.creationTimestamp >&2 || true
    k --request-timeout=10s logs deployment/strimzi-cluster-operator --tail=40 >&2 || true
  fi
}
trap diagnose ERR

echo "[2] Creating cluster $CLUSTER and waiting for its node (timeout: 180s)."
quiet kind create cluster --name "$CLUSTER" --config kind.yaml \
  --kubeconfig "$KUBECONFIG" --wait 180s
node=$(kubectl --context "$CONTEXT" get nodes -o jsonpath='{.items[*].metadata.name}')
[[ "$node" == "$CLUSTER-control-plane" ]] || {
  echo "Unexpected lab node: $node" >&2
  false
}
quiet kubectl --context "$CONTEXT" wait node "$node" --for=condition=Ready --timeout=180s

echo '[3] Installing Strimzi and creating Kafka without chapter topics (timeouts: 300s/600s).'
quiet kubectl --context "$CONTEXT" create namespace "$NAMESPACE"
quiet k create -f ../common/strimzi-1.3.1/operator.yaml
quiet k rollout status deployment/strimzi-cluster-operator --timeout=300s
quiet k apply -f manifests/controllers.yaml -f manifests/brokers.yaml \
  -f manifests/kafka.yaml -f manifests/client.yaml
quiet k wait kafka/commerce-kafka --for=condition=Ready --timeout=600s
quiet k wait pod/kafka-client --for=condition=Ready --timeout=180s

topics=$(k exec kafka-client -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$BOOTSTRAP" --list)
for topic in orders order-latest legacy.orders; do
  if printf '%s\n' "$topics" | grep -Fxq "$topic"; then
    echo "Chapter topic exists before the learning steps: $topic" >&2
    false
  fi
done

echo 'Setup complete: Kafka, Topic Operator, and the Kafka CLI Pod are ready.'
echo 'No chapter topic, policy, or input record has been created.'
printf '\nCopy and run these commands in the current terminal:\n'
printf 'export KUBECONFIG=%q\n' "$KUBECONFIG"
printf 'kubectl config use-context %s\n' "$CONTEXT"
