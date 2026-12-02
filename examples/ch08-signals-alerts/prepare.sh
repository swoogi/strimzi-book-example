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

echo '[1] Checking tools, Docker connectivity, and existing lab resources.'
for tool in docker kind kubectl jq mktemp; do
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
    kubectl --context "$CONTEXT" --request-timeout=10s get pv >&2 || true
    k --request-timeout=10s get events --sort-by=.metadata.creationTimestamp >&2 || true
    k --request-timeout=10s logs deployment/strimzi-cluster-operator --tail=40 >&2 || true
  fi
}
trap diagnose ERR

echo "[2] Creating cluster $CLUSTER and dedicated local filesystems (timeout: 180s)."
quiet kind create cluster --name "$CLUSTER" --config kind.yaml \
  --kubeconfig "$KUBECONFIG" --wait 180s
node=$(kubectl --context "$CONTEXT" --request-timeout=15s \
  get nodes -o jsonpath='{.items[*].metadata.name}')
[[ "$node" == "$NODE" ]] || {
  echo "Unexpected lab node: $node" >&2
  false
}
quiet kubectl --context "$CONTEXT" wait node "$NODE" \
  --for=condition=Ready --timeout=180s
bash setup-storage.sh

echo '[3] Installing Strimzi and creating Kafka, empty topics, and the CLI Pod.'
quiet kubectl --context "$CONTEXT" create namespace "$NAMESPACE"
quiet k create -f ../common/strimzi-1.3.1/operator.yaml
quiet k rollout status deployment/strimzi-cluster-operator --timeout=300s
quiet k apply -f manifests/controllers.yaml -f manifests/brokers.yaml \
  -f manifests/kafka.yaml -f manifests/client.yaml
quiet k wait kafka/commerce-kafka --for=condition=Ready --timeout=600s
quiet k wait pod/kafka-client --for=condition=Ready --timeout=180s
quiet k apply -f manifests/topic.yaml
quiet k wait kafkatopic/orders --for=condition=Ready --timeout=180s
quiet k wait kafkatopic/healthcheck --for=condition=Ready --timeout=180s

pvcs=$(k get pvc -o jsonpath='{range .items[*]}{.metadata.name}{"="}{.status.phase}{"\n"}{end}' | sort)
[[ $(printf '%s\n' "$pvcs" | grep -c '=Bound$') -eq 3 ]] || {
  echo 'Expected exactly three bound Kafka PVCs.' >&2
  printf '%s\n' "$pvcs" >&2
  false
}
for topic in healthcheck orders; do
  offsets=$(k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server "$BOOTSTRAP" --topic "$topic")
  [[ "$offsets" == "$topic:0:0" ]] || {
    echo "Unexpected initial $topic offset: $offsets" >&2
    false
  }
done

echo '[4] Enabling Kafka metrics and installing the chapter monitoring baseline.'
quiet k apply -f manifests/metrics.yaml -f changes/kafka-metrics.yaml
generation=$(k get kafka "$KAFKA_CLUSTER" -o jsonpath='{.metadata.generation}')
bash wait-kafka.sh "$generation"
bash verify-exposure.sh
bash install-monitoring.sh
bash verify-source-endpoints.sh
bash verify-baseline.sh --collectors-only

trap - ERR
echo 'Setup complete: Kafka, three dedicated PVC filesystems, empty topics, and metrics are ready; alert rules are empty.'
echo 'No input records, consumer lag, scrape failure, or storage probe file exists.'
printf '\nCopy and run these commands in the current terminal:\n'
printf 'export KUBECONFIG=%q\n' "$KUBECONFIG"
printf 'kubectl config use-context %s\n' "$CONTEXT"
