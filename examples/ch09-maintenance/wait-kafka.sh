#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

expected_generation=${1:?Usage: bash wait-kafka.sh EXPECTED_GENERATION}
[[ "$expected_generation" =~ ^[0-9]+$ ]] || {
  echo "Expected generation must be an integer: $expected_generation" >&2
  exit 2
}

deadline=$((SECONDS + 600))
while (( SECONDS < deadline )); do
  if snapshot=$(k --request-timeout=15s get kafka "$KAFKA_CLUSTER" \
      -o jsonpath='{.metadata.generation}{"|"}{.status.observedGeneration}{"|"}{range .status.conditions[?(@.type=="Ready")]}{.status}{end}' 2>/dev/null); then
    if [[ "$snapshot" == "$expected_generation|$expected_generation|True" ]]; then
      k wait pod -l "strimzi.io/cluster=$KAFKA_CLUSTER,strimzi.io/pool-name=$NODE_POOL" \
        --for=condition=Ready --timeout=180s >/dev/null
      final=$(k get kafka "$KAFKA_CLUSTER" \
        -o jsonpath='{.metadata.generation}{"|"}{.status.observedGeneration}{"|"}{range .status.conditions[?(@.type=="Ready")]}{.status}{end}')
      [[ "$final" == "$expected_generation|$expected_generation|True" ]] || {
        echo "Kafka changed during final observation: $final" >&2
        exit 1
      }
      echo "generation|observedGeneration|Ready=$final"
      exit 0
    fi
    current=${snapshot%%|*}
    [[ "$current" == "$expected_generation" ]] || {
      echo "Kafka generation changed while waiting: expected=$expected_generation current=$current" >&2
      exit 1
    }
  fi
  sleep 3
done

echo "Timed out waiting for Kafka generation $expected_generation." >&2
k get kafka "$KAFKA_CLUSTER" -o yaml >&2 || true
k get pods >&2 || true
exit 1
