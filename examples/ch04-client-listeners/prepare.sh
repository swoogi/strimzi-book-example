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

echo '[1] Checking tools, fixed host ports, and existing lab resources.'
for tool in docker kind kubectl python3 mktemp; do
  command -v "$tool" >/dev/null || { echo "Required command not found: $tool" >&2; exit 1; }
done
quiet docker info
clusters=$(kind get clusters)
if printf '%s\n' "$clusters" | grep -Fxq "$CLUSTER"; then
  echo "Cluster $CLUSTER already exists. Review it and run bash cleanup.sh before retrying." >&2
  exit 1
fi
for path in "$KUBECONFIG" "$HOST_CLIENT_DIR"; do
  if [[ -e "$path" || -L "$path" ]]; then
    echo "Refusing to replace an existing lab path: $path" >&2
    exit 1
  fi
done
python3 check-host-ports.py

diagnose() {
  echo 'Setup failed. Review the status below, then use README troubleshooting and cleanup steps.' >&2
  if [[ -f "$KUBECONFIG" && ! -L "$KUBECONFIG" ]]; then
    k --request-timeout=10s get pods,pvc >&2 || true
    k --request-timeout=10s get events --sort-by=.metadata.creationTimestamp >&2 || true
    k --request-timeout=10s logs deployment/strimzi-cluster-operator --tail=40 >&2 || true
  fi
}
trap diagnose ERR

echo '[2] Creating the managed host Python client environment.'
mkdir -m 700 "$HOST_CLIENT_DIR"
printf '%s\n' 'strimzi-book ch04 managed host client' > "$HOST_CLIENT_DIR/.ch04-managed"
python3 -m venv "$HOST_CLIENT_DIR"
quiet "$HOST_PYTHON" -m pip install --disable-pip-version-check --no-cache-dir \
  --require-hashes -r requirements-host-client.txt
"$HOST_PYTHON" host-client.py runtime

echo "[3] Creating cluster $CLUSTER with fixed host port mappings (timeout: 180s)."
quiet kind create cluster --name "$CLUSTER" --config kind.yaml \
  --kubeconfig "$KUBECONFIG" --wait 180s
node=$(kubectl --context "$CONTEXT" get nodes -o jsonpath='{.items[*].metadata.name}')
[[ "$node" == "$CLUSTER-control-plane" ]] || {
  echo "Unexpected lab node: $node" >&2
  false
}
quiet kubectl --context "$CONTEXT" wait node "$node" --for=condition=Ready --timeout=180s

echo '[4] Installing Strimzi and creating the internal-only Kafka start state.'
quiet kubectl --context "$CONTEXT" create namespace "$NAMESPACE"
quiet k create -f ../common/strimzi-1.3.1/operator.yaml
quiet k rollout status deployment/strimzi-cluster-operator --timeout=300s
quiet k apply -f manifests/controllers.yaml -f manifests/brokers.yaml \
  -f manifests/kafka-internal.yaml
quiet k wait kafka/commerce-kafka --for=condition=Ready --timeout=600s
quiet k apply -f manifests/topic.yaml -f manifests/client.yaml
quiet k wait kafkatopic/orders --for=condition=Ready --timeout=180s
quiet k wait pod/kafka-client --for=condition=Ready --timeout=180s

node_ids=$(k get kafkanodepool brokers -o jsonpath='{.status.nodeIds}')
controller_ids=$(k get kafkanodepool controllers -o jsonpath='{.status.nodeIds}')
[[ "$node_ids" == '[0,1]' && "$controller_ids" == '[2]' ]] || {
  echo "Unexpected Kafka node IDs: brokers=$node_ids controllers=$controller_ids" >&2
  false
}
external_services=$(k get service -l strimzi.io/cluster=commerce-kafka \
  -o jsonpath='{range .items[?(@.spec.type=="NodePort")]}{.metadata.name}{"\n"}{end}')
[[ -z "$external_services" ]] || {
  echo "External listener services exist before the chapter change: $external_services" >&2
  false
}

echo 'Setup complete: internal-only Kafka, orders topic, Pod CLI, and host Python client are ready.'
echo 'The host ports are mapped by kind, but no external Kafka listener Service exists yet.'
printf '\nCopy and run these commands in the current terminal:\n'
printf 'export KUBECONFIG=%q\n' "$KUBECONFIG"
printf 'kubectl config use-context %s\n' "$CONTEXT"
