#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
export KUBECONFIG="$PWD/.kubeconfig"
context=kind-strimzi-ch02-model
command -v kubectl >/dev/null || { echo 'Required command not found: kubectl' >&2; exit 1; }
[[ -f "$KUBECONFIG" ]] || { echo 'Lab kubeconfig not found. Complete prepare.sh first.' >&2; exit 1; }
k() { kubectl --context "$context" --request-timeout=15s -n kafka "$@"; }
trap 'echo "Topic inspection failed. Check the lab connection and orders status." >&2' ERR

echo 'KafkaTopic orders: declaration and reported status'
k get kafkatopic orders \
  -o jsonpath='metadata.generation: {.metadata.generation}{"\n"}spec.partitions: {.spec.partitions}{"\n"}spec.replicas: {.spec.replicas}{"\n"}spec.config.retention.ms: {.spec.config.retention\.ms}{"\n"}status.observedGeneration: {.status.observedGeneration}{"\n"}status.conditions: {.status.conditions}{"\n"}'
echo 'Kafka topic orders: actual partitions and replicas'
k exec kafka-client -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server model-kafka-kafka-bootstrap:9092 --describe --topic orders
echo 'Kafka topic orders: actual dynamic configuration'
k exec kafka-client -- /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server model-kafka-kafka-bootstrap:9092 \
  --entity-type topics --entity-name orders --describe
echo 'Topic inspection complete. Compare declaration, reported status, and actual Kafka configuration.'
