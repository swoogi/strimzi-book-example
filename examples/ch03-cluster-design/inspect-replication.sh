#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
export KUBECONFIG="$PWD/.kubeconfig"
context=kind-strimzi-ch03-design
command -v kubectl >/dev/null || { echo 'Required command not found: kubectl' >&2; exit 1; }
[[ -f "$KUBECONFIG" ]] || { echo 'Lab kubeconfig not found. Complete prepare.sh first.' >&2; exit 1; }
k() { kubectl --context "$context" --request-timeout=30s -n kafka "$@"; }
trap 'echo "Inspection failed. Check the lab resources and connection; no resources were changed." >&2' ERR

echo 'KafkaNodePool node IDs (assigned across the whole Kafka cluster):'
k get kafkanodepool controllers brokers \
  -o custom-columns='POOL:.metadata.name,ROLES:.spec.roles,NODE-IDS:.status.nodeIds'
echo
echo 'Kafka topic orders: replication factor, replicas, ISR, and minimum ISR'
k exec kafka-client -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9092 --describe --topic orders
echo
echo 'Kafka metadata quorum: voters and replication progress'
k exec kafka-client -- /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9092 describe --replication
