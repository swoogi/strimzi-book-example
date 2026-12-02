#!/usr/bin/env bash
set -euo pipefail

LAB_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CLUSTER=strimzi-ch13-storage-recovery
CONTEXT=kind-strimzi-ch13-storage-recovery
NODE=strimzi-ch13-storage-recovery-control-plane
NAMESPACE=kafka
KAFKA_CLUSTER=commerce-kafka
BOOTSTRAP=commerce-kafka-kafka-bootstrap:9092
TOPIC=orders
GROUP=fulfillment
export KUBECONFIG="$LAB_DIR/.kubeconfig"

k() {
  kubectl --context "$CONTEXT" -n "$NAMESPACE" "$@"
}

require_lab() {
  command -v kubectl >/dev/null || {
    echo 'Required command not found: kubectl' >&2
    return 1
  }
  [[ -f "$KUBECONFIG" && ! -L "$KUBECONFIG" ]] || {
    echo "Lab kubeconfig is missing or unsafe: $KUBECONFIG" >&2
    return 1
  }
  local current_context node
  current_context=$(kubectl --kubeconfig "$KUBECONFIG" config current-context)
  [[ "$current_context" == "$CONTEXT" ]] || {
    echo "Unexpected kubeconfig context: $current_context" >&2
    return 1
  }
  node=$(kubectl --context "$CONTEXT" --request-timeout=10s \
    get nodes -o jsonpath='{.items[*].metadata.name}')
  [[ "$node" == "$NODE" ]] || {
    echo "Unexpected lab node: $node" >&2
    return 1
  }
}
