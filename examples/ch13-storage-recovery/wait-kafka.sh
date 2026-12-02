#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

timeout=${1:-600}
echo "Waiting up to ${timeout}s for Kafka Ready, six Kafka nodes, and the CLI Pod."
k wait kafka/"$KAFKA_CLUSTER" --for=condition=Ready --timeout="${timeout}s"
for id in 0 1 2; do
  k wait pod/"commerce-kafka-controllers-$id" --for=condition=Ready --timeout="${timeout}s"
done
for id in 3 4 5; do
  k wait pod/"commerce-kafka-brokers-$id" --for=condition=Ready --timeout="${timeout}s"
done
k wait pod/kafka-client --for=condition=Ready --timeout=180s
ready=$(k get pod -l "strimzi.io/cluster=$KAFKA_CLUSTER,strimzi.io/kind=Kafka" \
  -o json | jq -r '[.items[] |
    select(.metadata.labels["strimzi.io/pool-name"]=="controllers" or
           .metadata.labels["strimzi.io/pool-name"]=="brokers") |
    select(.status.conditions[]? | select(.type=="Ready" and .status=="True"))] | length')
[[ "$ready" -eq 6 ]] || {
  echo "Expected six ready Kafka nodes, found $ready." >&2
  exit 1
}
echo "Kafka ready_nodes=$ready"
