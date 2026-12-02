#!/usr/bin/env bash
set -Eeuo pipefail

quiet() {
  local output_file ch12_exit
  output_file=$(mktemp)
  if "$@" >"$output_file" 2>&1; then
    rm -f -- "$output_file"
    return 0
  else
    ch12_exit=$?
    cat "$output_file" >&2
    rm -f -- "$output_file"
    return "$ch12_exit"
  fi
}

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
export KIND_EXPERIMENTAL_PROVIDER=docker

echo '[1] Checking tools, Docker connectivity, and isolated target names.'
for tool in docker kind kubectl jq awk comm cmp mktemp; do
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
mkdir -p .state/snapshots
if find .state -mindepth 1 ! -path '.state/snapshots' ! -name .gitkeep -print -quit | grep -q .; then
  echo 'The lab state directory is not empty. Review it and run bash cleanup.sh before retrying.' >&2
  exit 1
fi

diagnose() {
  echo 'Setup failed. Review these chapter-only resources, then run bash cleanup.sh.' >&2
  if [[ -f "$KUBECONFIG" && ! -L "$KUBECONFIG" ]]; then
    kubectl --context "$CONTEXT" --request-timeout=10s get nodes >&2 || true
    k --request-timeout=10s get pods,pvc >&2 || true
    k --request-timeout=10s get events --sort-by=.metadata.creationTimestamp >&2 || true
  fi
}
trap diagnose ERR

echo "[2] Creating $CLUSTER with the pinned Kubernetes node image (timeout: 240s)."
quiet kind create cluster --name "$CLUSTER" --config kind.yaml \
  --kubeconfig "$KUBECONFIG" --wait 240s
require_lab
quiet kubectl --context "$CONTEXT" wait node --all --for=condition=Ready --timeout=180s

echo '[3] Installing Strimzi 1.3.1 and waiting for the Cluster Operator (timeout: 300s).'
quiet kubectl --context "$CONTEXT" create namespace "$NAMESPACE"
quiet k create -f ../common/strimzi-1.3.1/operator.yaml
quiet k rollout status deployment/strimzi-cluster-operator --timeout=300s

echo '[4] Creating the Kafka 4.3.1 KRaft baseline (timeout: 600s).'
quiet k apply -f manifests/node-pool.yaml -f manifests/kafka.yaml
quiet k wait kafka/$KAFKA_CLUSTER --for=condition=Ready --timeout=600s
quiet k wait pod -l strimzi.io/name=$KAFKA_CLUSTER-kafka --for=condition=Ready --timeout=300s
broker_count=$(k get pods -l strimzi.io/name=$KAFKA_CLUSTER-kafka -o name | wc -l | tr -d ' ')
[[ "$broker_count" == 3 ]] || {
  echo "Expected three Kafka pods, found $broker_count." >&2
  exit 1
}
quiet k apply -f manifests/topic.yaml -f manifests/priority-topic.yaml -f manifests/client.yaml
quiet k wait kafkatopic/$TOPIC --for=condition=Ready --timeout=180s
quiet k wait kafkatopic/priority-orders --for=condition=Ready --timeout=180s
quiet k wait pod/kafka-client --for=condition=Ready --timeout=180s

echo '[5] Starting observable traffic and verifying exact acknowledged event IDs.'
quiet k apply -f manifests/traffic.yaml
quiet k rollout status deployment/diagnostic-producer --timeout=180s
quiet k rollout status deployment/diagnostic-consumer --timeout=180s
bash verify-traffic.sh baseline

trap - ERR
echo 'Setup complete: Kafka, the topic, observation client, and verified traffic are ready.'
printf '\nCopy and run these commands in the current terminal:\n'
printf 'export KUBECONFIG=%q\n' "$KUBECONFIG"
printf 'kubectl config use-context %s\n' "$CONTEXT"
