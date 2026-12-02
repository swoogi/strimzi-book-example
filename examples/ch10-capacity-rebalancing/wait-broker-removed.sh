#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

broker=${1:-}
[[ "$broker" == 3 ]] || {
  echo 'Usage: bash wait-broker-removed.sh 3' >&2
  exit 1
}

echo 'Waiting for broker 3 to leave the Pod and current node-pool status (600s).'
deadline=$((SECONDS + 600))
node_ids=
desired=
ready_replicas=
pod_name=
kafka_generation=
kafka_observed=
kafka_ready=
while (( SECONDS < deadline )); do
  node_ids=$(k get kafkanodepool brokers -o jsonpath='{.status.nodeIds}')
  desired=$(k get kafkanodepool brokers -o jsonpath='{.spec.replicas}')
  ready_replicas=$(k get kafkanodepool brokers -o jsonpath='{.status.replicas}')
  pod_name=$(k --request-timeout=10s get pods \
    --field-selector metadata.name=commerce-kafka-brokers-3 \
    -o jsonpath='{.items[*].metadata.name}')
  kafka_generation=$(k get kafka commerce-kafka -o jsonpath='{.metadata.generation}')
  kafka_observed=$(k get kafka commerce-kafka -o jsonpath='{.status.observedGeneration}')
  kafka_ready=$(k get kafka commerce-kafka \
    -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')
  if [[ "$node_ids" == '[0,1]' && "$desired" == 2 && \
        "$ready_replicas" == 2 && -z "$pod_name" && "$kafka_ready" == True && \
        "$kafka_observed" == "$kafka_generation" ]]; then
    printf 'Broker removal verified: nodeIds=%s desired=%s ready=%s pod=absent kafka_generation=%s Ready=True\n' \
      "$node_ids" "$desired" "$ready_replicas" "$kafka_observed"
    exit 0
  fi
  sleep 2
done

k get kafkanodepool brokers -o yaml >&2 || true
k get pods >&2 || true
echo "Broker removal incomplete: nodeIds=$node_ids desired=$desired ready=$ready_replicas pod=${pod_name:-absent} kafka_generation=$kafka_observed/$kafka_generation Ready=${kafka_ready:-absent}." >&2
exit 1
