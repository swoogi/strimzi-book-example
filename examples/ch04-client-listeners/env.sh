#!/usr/bin/env bash
set -euo pipefail

LAB_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CLUSTER=strimzi-ch04-listeners
CONTEXT=kind-strimzi-ch04-listeners
NAMESPACE=kafka
export KUBECONFIG="$LAB_DIR/.kubeconfig"
HOST_CLIENT_DIR="$LAB_DIR/.host-client-venv"
HOST_PYTHON="$HOST_CLIENT_DIR/bin/python"

k() {
  kubectl --context "$CONTEXT" -n "$NAMESPACE" "$@"
}

orders_end_offset() {
  local bootstrap=${1:?Usage: orders_end_offset BOOTSTRAP_SERVER}
  local output
  if ! output=$(k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server "$bootstrap" --topic orders --time -1); then
    echo 'Could not read the orders partition end offset.' >&2
    return 1
  fi
  printf '%s\n' "$output" >&2
  [[ "$output" =~ ^orders:0:([0-9]+)$ ]] || {
    echo "Expected exactly one orders:0:<integer> end offset: $output" >&2
    return 1
  }
  printf '%s\n' "${BASH_REMATCH[1]}"
}

require_lab() {
  [[ -f "$KUBECONFIG" && ! -L "$KUBECONFIG" ]] || {
    echo "Lab kubeconfig is missing or unsafe: $KUBECONFIG" >&2
    return 1
  }
  [[ -x "$HOST_PYTHON" && -f "$HOST_CLIENT_DIR/.ch04-managed" ]] || {
    echo 'The managed host client environment is missing. Run bash prepare.sh.' >&2
    return 1
  }
  local current_context
  current_context=$(kubectl --kubeconfig "$KUBECONFIG" config current-context)
  [[ "$current_context" == "$CONTEXT" ]] || {
    echo "Unexpected kubeconfig context: $current_context" >&2
    return 1
  }
  kubectl --context "$CONTEXT" --request-timeout=10s get node >/dev/null
}
