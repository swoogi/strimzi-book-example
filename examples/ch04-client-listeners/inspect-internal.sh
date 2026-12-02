#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

bootstrap=commerce-kafka-kafka-bootstrap:9092
echo "Internal bootstrap: $bootstrap"
output=$(k exec kafka-client -- /opt/kafka/bin/kafka-broker-api-versions.sh \
  --bootstrap-server "$bootstrap")
printf '%s\n' "$output"
for node_id in 0 1; do
  expected="commerce-kafka-brokers-$node_id.commerce-kafka-kafka-brokers.kafka.svc:9092"
  printf '%s\n' "$output" | grep -F "$expected" >/dev/null || {
    echo "Internal broker endpoint missing from metadata: $expected" >&2
    exit 1
  }
done
echo 'Internal metadata contains both broker Service DNS endpoints.'
