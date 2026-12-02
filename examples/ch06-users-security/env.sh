#!/usr/bin/env bash
set -euo pipefail

LAB_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CLUSTER=strimzi-ch06-users-security
CONTEXT=kind-strimzi-ch06-users-security
NAMESPACE=kafka
KAFKA_CLUSTER=commerce-kafka
PLAIN_BOOTSTRAP=commerce-kafka-kafka-bootstrap:9092
SCRAM_BOOTSTRAP=commerce-kafka-kafka-bootstrap:9093
MTLS_BOOTSTRAP=commerce-kafka-kafka-bootstrap:9094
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
  [[ "$node" == "$CLUSTER-control-plane" ]] || {
    echo "Unexpected lab node: $node" >&2
    return 1
  }
}
