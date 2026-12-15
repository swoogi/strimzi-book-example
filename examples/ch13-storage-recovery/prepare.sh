#!/usr/bin/env bash
set -Eeuo pipefail

quiet() {
  local output_file ch13_exit
  output_file=$(mktemp)
  if "$@" >"$output_file" 2>&1; then
    rm -f -- "$output_file"
    return 0
  else
    ch13_exit=$?
    cat "$output_file" >&2
    rm -f -- "$output_file"
    return "$ch13_exit"
  fi
}

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
export KIND_EXPERIMENTAL_PROVIDER=docker

echo '[1] Checking tools, Docker connectivity, and isolated target names.'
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
if find .state -mindepth 1 ! -name .gitkeep -print -quit | grep -q .; then
  echo 'The lab state directory is not empty. Review it and run bash cleanup.sh before retrying.' >&2
  exit 1
fi

diagnose() {
  echo 'Setup failed. Review these chapter-only resources, then run bash cleanup.sh.' >&2
  if [[ -f "$KUBECONFIG" && ! -L "$KUBECONFIG" ]]; then
    kubectl --context "$CONTEXT" --request-timeout=10s get nodes,pv >&2 || true
    k --request-timeout=10s get pods,pvc >&2 || true
    k --request-timeout=10s get events --sort-by=.metadata.creationTimestamp >&2 || true
  fi
}
trap diagnose ERR

echo "[2] Creating $CLUSTER and its seven isolated filesystems (timeout: 240s)."
quiet kind create cluster --name "$CLUSTER" --config kind.yaml \
  --kubeconfig "$KUBECONFIG" --wait 240s
require_lab
quiet kubectl --context "$CONTEXT" wait node "$NODE" --for=condition=Ready --timeout=180s
quiet kubectl --context "$CONTEXT" create namespace "$NAMESPACE"
bash setup-storage.sh

echo '[3] Installing Strimzi and creating separate three-node controller and broker pools.'
quiet k create -f ../common/strimzi-1.4.0/operator.yaml
quiet k rollout status deployment/strimzi-cluster-operator --timeout=300s
quiet k apply -f manifests/controllers.yaml -f manifests/brokers.yaml \
  -f manifests/kafka.yaml -f manifests/client.yaml
quiet k wait kafka/"$KAFKA_CLUSTER" --for=condition=Ready --timeout=600s
quiet k wait pod/kafka-client --for=condition=Ready --timeout=180s
quiet k apply -f manifests/topic.yaml -f manifests/probe-topic.yaml
quiet k wait kafkatopic/"$TOPIC" kafkatopic/storage-failure-probe \
  --for=condition=Ready --timeout=180s

echo '[4] Verifying deployed versions, PVC bindings, the empty topic, and the spare filesystem.'
versions=$(k get kafka "$KAFKA_CLUSTER" \
  -o jsonpath='{.status.operatorLastSuccessfulVersion}{" "}{.status.kafkaVersion}{" "}{.status.kafkaMetadataVersion}')
printf 'Operator, Kafka, and metadata versions: %s\n' "$versions"
[[ "$versions" == '1.4.0 4.4.0 4.4-IV2' ]]
for id in 0 1 2; do
  pvc="data-0-commerce-kafka-controllers-$id"
  pv=$(k get pvc "$pvc" -o jsonpath='{.spec.volumeName}')
  [[ "$pv" == "ch13-controller-$id" ]]
done
for id in 3 4 5; do
  pvc="data-0-commerce-kafka-brokers-$id"
  pv=$(k get pvc "$pvc" -o jsonpath='{.spec.volumeName}')
  [[ "$pv" == "ch13-broker-$id" ]]
done
if kubectl --context "$CONTEXT" get pv ch13-broker-3-replacement >/dev/null 2>&1; then
  echo 'The replacement PV exists before the recovery step.' >&2
  exit 1
fi
docker exec "$NODE" test -f \
  /var/local/strimzi-ch13-storage-recovery/volumes/broker-3-replacement/.ch13-blank-volume
offset=$(k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC")
[[ "$offset" == 'orders:0:0' ]]

trap - ERR
echo 'Setup complete: separate controller and broker pools, six bound 256Mi PVs, an empty orders topic, and one unexposed blank replacement filesystem are ready.'
printf '\nCopy and run these commands in the current terminal:\n'
printf 'export KUBECONFIG=%q\n' "$KUBECONFIG"
printf 'kubectl config use-context %s\n' "$CONTEXT"
