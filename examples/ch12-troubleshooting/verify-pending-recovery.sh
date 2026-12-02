#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab
pod="$KAFKA_CLUSTER-$NODE_POOL-2"
[[ -f .state/pending-pod.uid ]] || {
  echo 'Missing Pending pod UID checkpoint.' >&2
  exit 1
}
before_uid=$(<.state/pending-pod.uid)
k wait pod/"$pod" --for=condition=Ready --timeout=300s >/dev/null
after_uid=$(k get pod "$pod" -o jsonpath='{.metadata.uid}')
node_name=$(k get pod "$pod" -o jsonpath='{.spec.nodeName}')
[[ "$after_uid" == "$before_uid" ]] || {
  echo 'The recovered Pod is not the same Pod that was Pending.' >&2
  exit 1
}
ready_count=$(k get pods -l strimzi.io/name=$KAFKA_CLUSTER-kafka -o json | \
  jq '[.items[] | select(any(.status.conditions[]?; .type=="Ready" and .status=="True"))] | length')
[[ "$ready_count" == 3 ]] || {
  echo "Expected three Ready Kafka pods, found $ready_count." >&2
  exit 1
}
pool_json=$(k get kafkanodepool "$NODE_POOL" -o json)
pool_generation=$(jq -r '.metadata.generation' <<<"$pool_json")
pool_observed=$(jq -r '.status.observedGeneration // "none"' <<<"$pool_json")
printf 'placement_recovery node_pool_generation=%s node_pool_observedGeneration=%s pod=%s uid_before=%s uid_after=%s node=%s ready_kafka_pods=3\n' \
  "$pool_generation" "$pool_observed" "$pod" "$before_uid" "$after_uid" "$node_name"
