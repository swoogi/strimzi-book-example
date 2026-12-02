#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
[[ -f .kubeconfig ]] || { echo 'Lab kubeconfig not found.' >&2; exit 1; }
export KUBECONFIG="$PWD/.kubeconfig"

offset_line=$(kubectl --context kind-strimzi-ch01-first -n kafka \
  exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server first-kafka-kafka-bootstrap:9092 \
  --topic orders --time latest)
if [[ ! "$offset_line" =~ ^orders:0:([0-9]+)$ ]]; then
  printf 'Expected one orders:0:<integer> line, got: %q\n' "$offset_line" >&2
  exit 1
fi
printf '%s\n' "${BASH_REMATCH[1]}"
