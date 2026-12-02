#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

expected_operator=${1:?Usage: bash wait-kafka.sh OPERATOR KAFKA METADATA}
expected_kafka=${2:?Usage: bash wait-kafka.sh OPERATOR KAFKA METADATA}
expected_metadata=${3:?Usage: bash wait-kafka.sh OPERATOR KAFKA METADATA}
deadline=$((SECONDS + 900))

while (( SECONDS < deadline )); do
  generation=$(k get kafka "$KAFKA_CLUSTER" -o jsonpath='{.metadata.generation}' 2>/dev/null || true)
  snapshot=$(k get kafka "$KAFKA_CLUSTER" -o jsonpath='{.status.observedGeneration}{"|"}{range .status.conditions[?(@.type=="Ready")]}{.status}{end}{"|"}{.status.operatorLastSuccessfulVersion}{"|"}{.status.kafkaVersion}{"|"}{.status.kafkaMetadataVersion}' 2>/dev/null || true)
  expected="$generation|True|$expected_operator|$expected_kafka|$expected_metadata"
  if [[ -n "$generation" && "$snapshot" == "$expected" ]]; then
    if k wait pod -l "strimzi.io/cluster=$KAFKA_CLUSTER,strimzi.io/pool-name=$NODE_POOL" \
        --for=condition=Ready --timeout=30s >/dev/null 2>&1; then
      pod_count=$(k get pod -l "strimzi.io/cluster=$KAFKA_CLUSTER,strimzi.io/pool-name=$NODE_POOL" \
        -o json | jq '[.items[] | select(.metadata.deletionTimestamp == null)] | length')
      [[ "$pod_count" -eq 3 ]] && {
        printf 'generation=%s observed=%s Ready=True operator=%s kafka=%s metadata=%s pods=3/3\n' \
          "$generation" "$generation" "$expected_operator" "$expected_kafka" "$expected_metadata"
        exit 0
      }
    fi
  fi
  sleep 3
done

echo "Timed out waiting for operator=$expected_operator kafka=$expected_kafka metadata=$expected_metadata." >&2
k get kafka "$KAFKA_CLUSTER" -o yaml >&2 || true
k get pods -o wide >&2 || true
exit 1
