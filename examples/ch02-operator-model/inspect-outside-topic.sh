#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
export KUBECONFIG="$PWD/.kubeconfig"
context=kind-strimzi-ch02-model
command -v kubectl >/dev/null || { echo 'Required command not found: kubectl' >&2; exit 1; }
[[ -f "$KUBECONFIG" ]] || { echo 'Lab kubeconfig not found. Complete prepare.sh first.' >&2; exit 1; }
k() { kubectl --context "$context" --request-timeout=15s "$@"; }
trap 'echo "Outside-topic inspection failed. Check that the CR was applied in outside." >&2' ERR

echo 'KafkaTopic CRs visible through the Kubernetes API'
k get kafkatopics -A
echo 'outside/outside-orders status after the observation interval'
k -n outside get kafkatopic outside-orders \
  -o custom-columns='NAMESPACE:.metadata.namespace,NAME:.metadata.name,GENERATION:.metadata.generation,OBSERVED:.status.observedGeneration,READY:.status.conditions[0].status'
status=$(k -n outside get kafkatopic outside-orders -o jsonpath='{.status}')
if [[ -n "$status" ]]; then
  printf 'Unexpected status found: %s\n' "$status" >&2
  exit 1
fi
echo 'Kafka topics matching outside-orders'
topic_list=$(k -n kafka exec kafka-client -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server model-kafka-kafka-bootstrap:9092 --list)
matches=$(grep -Fx 'outside-orders' <<< "$topic_list" || true)
if [[ -n "$matches" ]]; then
  printf '%s\n' "$matches"
  echo 'Unexpected Kafka topic found.' >&2
  exit 1
fi
echo '<none>'
echo 'Inspection complete. The CR is stored, but its status and Kafka topic are absent.'
