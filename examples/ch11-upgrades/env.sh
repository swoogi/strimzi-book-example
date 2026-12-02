#!/usr/bin/env bash
set -euo pipefail

LAB_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CLUSTER=strimzi-ch11-upgrades
CONTEXT=kind-strimzi-ch11-upgrades
NAMESPACE=kafka
KAFKA_CLUSTER=commerce-kafka
NODE_POOL=upgrade
BOOTSTRAP=commerce-kafka-kafka-bootstrap:9092
MAX_ACK_GAP_SECONDS=30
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
    echo "The kubeconfig does not point to the chapter 11 cluster: $nodes" >&2
    return 1
  }
}
