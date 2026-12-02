#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab
label=${1:?Usage: bash snapshot.sh LABEL}
[[ "$label" =~ ^[a-z0-9][a-z0-9-]*$ ]] || {
  echo 'Label must contain lowercase letters, numbers, and hyphens.' >&2
  exit 1
}
snapshot_dir=".state/snapshots/$label"
if [[ -e "$snapshot_dir" ]]; then
  echo "Snapshot already exists: $snapshot_dir" >&2
  exit 1
fi
mkdir -p "$snapshot_dir"

k get kafka "$KAFKA_CLUSTER" -o yaml >"$snapshot_dir/kafka.yaml"
k get kafkanodepool "$NODE_POOL" -o yaml >"$snapshot_dir/node-pool.yaml"
k get kafkatopic "$TOPIC" priority-orders -o yaml >"$snapshot_dir/topics.yaml"
k get strimzipodset -o yaml >"$snapshot_dir/podsets.yaml"
k get pods -o wide >"$snapshot_dir/pods.txt"
k get pods -o json >"$snapshot_dir/pods.json"
k get services,endpointslices -o wide >"$snapshot_dir/network.txt"
k get events --sort-by=.metadata.creationTimestamp >"$snapshot_dir/events.txt"
k logs deployment/strimzi-cluster-operator --since=20m >"$snapshot_dir/cluster-operator.log"
producer_pod=$(k get pods -l app=diagnostic-producer --field-selector=status.phase=Running \
  --sort-by=.metadata.creationTimestamp -o name | tail -1)
consumer_pod=$(k get pods -l app=diagnostic-consumer --field-selector=status.phase=Running \
  --sort-by=.metadata.creationTimestamp -o name | tail -1)
[[ -n "$producer_pod" ]] && k logs "$producer_pod" >"$snapshot_dir/producer.log"
[[ -n "$consumer_pod" ]] && k logs "$consumer_pod" >"$snapshot_dir/consumer.log"
if k get deployment "$KAFKA_CLUSTER-entity-operator" >/dev/null 2>&1; then
  k logs deployment/"$KAFKA_CLUSTER-entity-operator" -c topic-operator --since=20m \
    >"$snapshot_dir/topic-operator.log" || true
fi
k exec kafka-client -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$BOOTSTRAP" --describe --topic "$TOPIC" \
  >"$snapshot_dir/topic-describe.txt" 2>&1 || true
k exec kafka-client -- /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server "$BOOTSTRAP" --entity-type topics --entity-name "$TOPIC" --describe \
  >"$snapshot_dir/topic-config.txt" 2>&1 || true
k exec kafka-client -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$BOOTSTRAP" --describe --topic priority-orders \
  >"$snapshot_dir/priority-topic-describe.txt" 2>&1 || true
k exec kafka-client -- /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server "$BOOTSTRAP" --entity-type topics --entity-name priority-orders --describe \
  >"$snapshot_dir/priority-topic-config.txt" 2>&1 || true
k exec kafka-client -- /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server "$BOOTSTRAP" --describe --group diagnostic-observer \
  >"$snapshot_dir/group.txt" 2>&1 || true

echo "Snapshot captured without changing cluster resources: $snapshot_dir"
