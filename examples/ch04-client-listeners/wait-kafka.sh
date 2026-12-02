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

snapshot_fields() {
  "$HOST_PYTHON" -c '
import json
import sys

obj = json.load(sys.stdin)
generation = obj.get("metadata", {}).get("generation")
if not isinstance(generation, int):
    raise SystemExit("Kafka snapshot has no integer metadata.generation")
status = obj.get("status") or {}
observed = status.get("observedGeneration")
if observed is not None and not isinstance(observed, int):
    raise SystemExit("Kafka snapshot has an invalid status.observedGeneration")
ready = [
    condition.get("status")
    for condition in status.get("conditions") or []
    if condition.get("type") == "Ready"
]
if len(ready) > 1 or any(value not in ("True", "False", "Unknown") for value in ready):
    raise SystemExit("Kafka snapshot has invalid Ready conditions")
listeners = json.dumps(status.get("listeners") or [], separators=(",", ":"))
separator = chr(31)
print(separator.join((str(generation), str(observed) if observed is not None else "", ready[0] if ready else "", listeners)))
' <<<"$1"
}

while (( SECONDS < deadline )); do
  snapshot=$(k get kafka commerce-kafka -o json)
  fields=$(snapshot_fields "$snapshot")
  IFS=$'\x1f' read -r generation observed ready listeners <<<"$fields"
  broker_count=$(k get pod \
    -l 'strimzi.io/cluster=commerce-kafka,strimzi.io/pool-name=brokers' \
    -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' | sed '/^$/d' | wc -l | tr -d ' ')
  if [[ "$generation" != "$expected_generation" ]]; then
    echo "Kafka generation changed while waiting: expected=$expected_generation current=$generation" >&2
    exit 1
  fi
  if [[ "$generation" == "$observed" && "$ready" == True && "$broker_count" == 2 ]]; then
    k wait pod -l 'strimzi.io/cluster=commerce-kafka,strimzi.io/pool-name=brokers' \
      --for=condition=Ready --timeout=180s
    services=$(k get service commerce-kafka-kafka-external-bootstrap \
      commerce-kafka-brokers-0 commerce-kafka-brokers-1 \
      -o jsonpath='{range .items[*]}{.metadata.name}{"="}{.spec.type}{":"}{.spec.ports[0].nodePort}{"\n"}{end}')
    for expected in \
      'commerce-kafka-kafka-external-bootstrap=NodePort:30092' \
      'commerce-kafka-brokers-0=NodePort:30093' \
      'commerce-kafka-brokers-1=NodePort:30094'; do
      printf '%s\n' "$services" | grep -Fx "$expected" >/dev/null || {
        echo "Expected external Service mapping missing: $expected" >&2
        exit 1
      }
    done
    final_snapshot=$(k get kafka commerce-kafka -o json)
    final_fields=$(snapshot_fields "$final_snapshot")
    IFS=$'\x1f' read -r final_generation final_observed final_ready listeners <<<"$final_fields"
    if [[ "$final_generation" != "$expected_generation" ||
          "$final_observed" != "$expected_generation" ||
          "$final_ready" != True ]]; then
      echo "Kafka state changed before completion: expected=$expected_generation generation=$final_generation observed=$final_observed Ready=$final_ready" >&2
      exit 1
    fi
    printf '%s\n' "$listeners" | grep -F '"name":"external"' >/dev/null || {
      echo 'Kafka status does not contain the external listener.' >&2
      exit 1
    }
    echo "Kafka generation $final_generation is observed, Ready=True, and two broker Pods are Ready."
    printf '%s\n' "$services"
    printf '%s\n' "$listeners"
    exit 0
  fi
  sleep 3
done

echo "Timed out after ${timeout_seconds}s waiting for the current Kafka generation and two brokers." >&2
k get kafka commerce-kafka -o yaml >&2 || true
k get pods,service >&2 || true
exit 1
