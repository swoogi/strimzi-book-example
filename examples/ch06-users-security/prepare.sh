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
quiet kubectl --context "$CONTEXT" wait node "$node" \
  --for=condition=Ready --timeout=180s

echo '[3] Installing Strimzi and creating the initial Kafka, topic, and CLI Pod (timeouts: 300s/600s).'
quiet kubectl --context "$CONTEXT" create namespace "$NAMESPACE"
quiet k create -f ../common/strimzi-1.3.1/operator.yaml
quiet k rollout status deployment/strimzi-cluster-operator --timeout=300s
quiet k apply -f manifests/controllers.yaml -f manifests/brokers.yaml \
  -f manifests/kafka-initial.yaml -f manifests/client.yaml
quiet k wait kafka/commerce-kafka --for=condition=Ready --timeout=600s
quiet k wait pod/kafka-client --for=condition=Ready --timeout=180s
quiet k apply -f manifests/topic.yaml
quiet k wait kafkatopic/orders --for=condition=Ready --timeout=180s

users=$(k get kafkauser -o name)
[[ -z "$users" ]] || {
  echo "KafkaUser resources exist before the learning steps: $users" >&2
  false
}
offsets=$(k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server "$PLAIN_BOOTSTRAP" --topic orders)
[[ "$offsets" == 'orders:0:0' ]] || {
  echo "Unexpected initial orders offset: $offsets" >&2
  false
}

echo 'Setup complete: initial plaintext Kafka, orders topic, and Kafka CLI Pod are ready.'
echo 'No application KafkaUser, application credential or ACL, or input record has been created.'
printf '\nCopy and run these commands in the current terminal:\n'
printf 'export KUBECONFIG=%q\n' "$KUBECONFIG"
printf 'kubectl config use-context %s\n' "$CONTEXT"
