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
cluster=strimzi-ch02-model
context=kind-strimzi-ch02-model
k() { kubectl --context "$context" -n kafka "$@"; }

echo '[1] Checking required tools, Docker connectivity, and existing lab resources.'
for tool in docker kind kubectl sed; do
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
  kubectl --context "$context" --request-timeout=10s get pods -A >&2 || true
  k --request-timeout=10s get kafka,kafkanodepool,kafkatopic,pods,pvc >&2 || true
  k --request-timeout=10s get events --sort-by=.metadata.creationTimestamp >&2 || true
  kubectl --context "$context" -n strimzi-system --request-timeout=10s \
    logs deployment/strimzi-cluster-operator --tail=40 >&2 || true
}
trap diagnose ERR

echo "[2] Creating cluster $cluster and waiting for the node to become Ready (timeout: 180s)."
quiet kind create cluster --name "$cluster" --config kind.yaml \
  --kubeconfig "$KUBECONFIG" --wait 180s
node=$(kubectl --context "$context" get nodes -o jsonpath='{.items[*].metadata.name}')
[[ "$node" == "$cluster-control-plane" ]] || { echo "Unexpected lab node: $node" >&2; exit 1; }
quiet kubectl --context "$context" wait node "$node" --for=condition=Ready --timeout=180s

echo '[3] Creating the operator, managed, and outside-watch namespaces.'
quiet kubectl --context "$context" create namespace strimzi-system
quiet kubectl --context "$context" create namespace kafka
quiet kubectl --context "$context" create namespace outside

echo '[4] Installing Strimzi in strimzi-system to watch kafka (Operator timeout: 300s).'
sed 's/namespace: kafka/namespace: strimzi-system/g' \
  ../common/strimzi-1.3.1/operator.yaml |
  quiet kubectl --context "$context" create -n strimzi-system -f -
quiet kubectl --context "$context" apply -f manifests/operator-watch-kafka-rbac.yaml
quiet kubectl --context "$context" -n strimzi-system set env \
  deployment/strimzi-cluster-operator STRIMZI_NAMESPACE=kafka
quiet kubectl --context "$context" -n strimzi-system rollout status \
  deployment/strimzi-cluster-operator --timeout=300s

echo '[5] Configuring Kafka with Topic and User Operators (Kafka timeout: 600s).'
quiet k apply -f manifests/kafka.yaml
quiet k wait kafka/model-kafka --for=condition=Ready --timeout=600s

echo '[6] Creating the initial orders topic and client (timeout: 180s each).'
quiet k apply -f manifests/topic.yaml
quiet k wait kafkatopic/orders --for=condition=Ready --timeout=180s
quiet k apply -f manifests/client.yaml
quiet k wait pod/kafka-client --for=condition=Ready --timeout=180s

echo '[7] Sending and consuming three messages to verify the starting data.'
quiet k exec -i kafka-client -- /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server model-kafka-kafka-bootstrap:9092 --topic orders < data/orders.txt
consumer_log=$(mktemp)
trap 'rm -f -- "$consumer_log"' EXIT
if received=$(k exec kafka-client -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server model-kafka-kafka-bootstrap:9092 --topic orders \
  --from-beginning --max-messages 3 --timeout-ms 30000 2>"$consumer_log"); then
  :
else
  status=$?
  cat "$consumer_log" >&2
  diagnose
  exit "$status"
fi
if [[ "$received" != "$(<data/orders.txt)" ]]; then
  echo 'Order message verification failed. Received:' >&2
  printf '%s\n' "$received" >&2
  cat "$consumer_log" >&2
  exit 1
fi

echo 'Setup complete: the operator watches kafka; orders has 1 partition, retention 3600000ms, and 3 messages.'
printf '\nCopy and run these commands in the current terminal:\n'
printf 'export KUBECONFIG=%q\n' "$KUBECONFIG"
printf 'kubectl config use-context %s\n' "$context"
