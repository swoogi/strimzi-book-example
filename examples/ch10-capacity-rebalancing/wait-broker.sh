#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
echo 'Waiting for broker 3 and the node-pool status to become ready (600s total).'
end=$((SECONDS + 600))
while (( SECONDS < end )); do
  state=$(k --request-timeout=10s get pods -l strimzi.io/name=commerce-kafka-kafka \
    --field-selector metadata.name=commerce-kafka-brokers-3 \
    -o jsonpath='{.items[*].status.conditions[?(@.type=="Ready")].status}')
  node_ids=$(k get kafkanodepool brokers -o jsonpath='{.status.nodeIds}')
  if [[ "$state" == True && "$node_ids" == '[0,1,3]' ]]; then
    k get pod commerce-kafka-brokers-3
    printf 'KafkaNodePool status.nodeIds=%s\n' "$node_ids"
    exit 0
  fi
  sleep 2
done
echo 'Broker 3 did not become Ready. Check the node pool, Pods, and events.' >&2
exit 1
