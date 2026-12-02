#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

expected_generation=${1:?Usage: bash wait-kafka.sh EXPECTED_GENERATION}
[[ "$expected_generation" =~ ^[0-9]+$ ]] || {
  echo "Expected generation must be an integer: $expected_generation" >&2
  exit 2
}
timeout_seconds=600
deadline=$((SECONDS + timeout_seconds))
while (( SECONDS < deadline )); do
  snapshot=$(k --request-timeout=15s get kafka commerce-kafka -o jsonpath='{.metadata.generation}{"|"}{.status.observedGeneration}{"|"}{range .status.conditions[?(@.type=="Ready")]}{.status}{end}')
  if [[ "$snapshot" == "$expected_generation|$expected_generation|True" ]]; then
    k wait pod -l 'strimzi.io/cluster=commerce-kafka,strimzi.io/pool-name=brokers' \
      --for=condition=Ready --timeout=180s
    final=$(k --request-timeout=15s get kafka commerce-kafka -o jsonpath='{.metadata.generation}{"|"}{.status.observedGeneration}{"|"}{range .status.conditions[?(@.type=="Ready")]}{.status}{end}')
    [[ "$final" == "$expected_generation|$expected_generation|True" ]] || {
      echo "Kafka changed during final observation: $final" >&2
      exit 1
    }
    echo "Final generation|observedGeneration|Ready: $final"
    k get kafka commerce-kafka -o jsonpath='{range .status.listeners[*]}{.name}{"="}{.bootstrapServers}{"\n"}{end}'
    exit 0
  fi
  current=${snapshot%%|*}
  [[ "$current" == "$expected_generation" ]] || {
    echo "Kafka generation changed while waiting: expected=$expected_generation current=$current" >&2
    exit 1
  }
  sleep 3
done

echo "Timed out after ${timeout_seconds}s waiting for Kafka generation $expected_generation." >&2
k get kafka commerce-kafka -o yaml >&2 || true
k get pods,service >&2 || true
exit 1
