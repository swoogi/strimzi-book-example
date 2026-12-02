#!/usr/bin/env bash
set -euo pipefail

LAB_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CLUSTER=strimzi-ch09-maintenance
CONTEXT=kind-strimzi-ch09-maintenance
NAMESPACE=kafka
STORAGE_NAMESPACE=openebs
KAFKA_CLUSTER=commerce-kafka
NODE_POOL=maintenance
SCRAM_BOOTSTRAP=commerce-kafka-kafka-bootstrap:9093
MTLS_BOOTSTRAP=commerce-kafka-kafka-bootstrap:9094
export KUBECONFIG="$LAB_DIR/.kubeconfig"

k() {
  kubectl --context "$CONTEXT" -n "$NAMESPACE" "$@"
}

ks() {
  kubectl --context "$CONTEXT" -n "$STORAGE_NAMESPACE" "$@"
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
  nodes=$(kubectl --context "$CONTEXT" get nodes -o name | sort)
  [[ $(printf '%s\n' "$nodes" | grep -c .) -eq 4 ]] || {
    echo 'The chapter 9 lab must have exactly four kind nodes.' >&2
    return 1
  }
  [[ $(printf '%s\n' "$nodes" | grep -c "^node/${CLUSTER}-") -eq 4 ]] || {
    echo 'The kubeconfig does not point to the chapter 9 cluster.' >&2
    return 1
  }
}
