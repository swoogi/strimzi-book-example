#!/usr/bin/env bash
set -euo pipefail

LAB_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CLUSTER=strimzi-ch12-troubleshooting
CONTEXT=kind-strimzi-ch12-troubleshooting
NAMESPACE=kafka
KAFKA_CLUSTER=commerce-kafka
NODE_POOL=diagnostic
BOOTSTRAP=commerce-kafka-kafka-bootstrap:9092
TOPIC=orders
TOPIC_OPERATOR_ROLE=commerce-kafka-entity-operator
TOPIC_OPERATOR_SA=commerce-kafka-entity-operator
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
  local current_context nodes
  current_context=$(kubectl --kubeconfig "$KUBECONFIG" config current-context)
  [[ "$current_context" == "$CONTEXT" ]] || {
    echo "Unexpected kubeconfig context: $current_context" >&2
    return 1
  }
  nodes=$(kubectl --context "$CONTEXT" get nodes -o name)
  [[ "$nodes" == "node/$CLUSTER-control-plane" ]] || {
    echo "The kubeconfig does not point to the chapter 12 cluster: $nodes" >&2
    return 1
  }
}
