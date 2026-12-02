#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

resource=${1:-}
topic=${2:-$resource}
if [[ -z "$resource" || -z "$topic" ]]; then
  echo 'Usage: bash topic-state.sh RESOURCE [KAFKA_TOPIC]' >&2
  exit 2
fi

echo "KafkaTopic $resource: declaration and reported status"
k get kafkatopic "$resource" \
  -o jsonpath='generation: {.metadata.generation}{"\n"}spec.topicName: {.spec.topicName}{"\n"}spec.partitions: {.spec.partitions}{"\n"}spec.replicas: {.spec.replicas}{"\n"}status.observedGeneration: {.status.observedGeneration}{"\n"}status.conditions: {.status.conditions}{"\n"}'
echo "Kafka topic $topic: actual partitions and replicas"
k exec kafka-client -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$BOOTSTRAP" --describe --topic "$topic"
echo "Kafka topic $topic: actual dynamic configuration"
k exec kafka-client -- /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server "$BOOTSTRAP" --entity-type topics \
  --entity-name "$topic" --describe
