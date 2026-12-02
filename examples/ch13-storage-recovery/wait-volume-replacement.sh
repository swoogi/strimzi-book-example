#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

pvc=data-0-commerce-kafka-brokers-3
pod=commerce-kafka-brokers-3
old_pvc_uid=$(<.state/broker-3-pvc-before.uid)
old_pod_uid=$(<.state/broker-3-pod-before.uid)
old_node_ids=$(<.state/broker-node-ids-before.txt)
deadline=$((SECONDS + 600))
echo 'Waiting up to 600s for the blank replacement PV to bind and broker 3 to recover.'
while (( SECONDS < deadline )); do
  new_pv=$(k get pvc "$pvc" -o jsonpath='{.spec.volumeName}' 2>/dev/null || true)
  new_pvc_uid=$(k get pvc "$pvc" -o jsonpath='{.metadata.uid}' 2>/dev/null || true)
  new_pod_uid=$(k get pod "$pod" -o jsonpath='{.metadata.uid}' 2>/dev/null || true)
  ready=$(k get pod "$pod" \
    -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || true)
  if [[ "$new_pv" == ch13-broker-3-replacement && \
    "$new_pvc_uid" != "$old_pvc_uid" && "$new_pod_uid" != "$old_pod_uid" && \
    "$ready" == True ]]; then
    break
  fi
  sleep 3
done
[[ "$new_pv" == ch13-broker-3-replacement && \
  "$new_pvc_uid" != "$old_pvc_uid" && "$new_pod_uid" != "$old_pod_uid" && \
  "$ready" == True ]] || {
  echo 'The replacement broker did not become ready with the expected PVC and PV.' >&2
  exit 1
}
bash wait-kafka.sh 600
bash verify-state.sh 8 8 3 .state/orders-through-enospc.jsonl
new_node_ids=$(k get kafkanodepool brokers -o jsonpath='{.status.nodeIds}')
[[ "$new_node_ids" == "$old_node_ids" ]]
broker_versions=$(k exec kafka-client -- /opt/kafka/bin/kafka-broker-api-versions.sh \
  --bootstrap-server "$BOOTSTRAP")
grep -Eq '\(id: 3( | rack:)' <<<"$broker_versions"

old_phase=$(kubectl --context "$CONTEXT" get pv ch13-broker-3 \
  -o jsonpath='{.status.phase}')
new_phase=$(kubectl --context "$CONTEXT" get pv ch13-broker-3-replacement \
  -o jsonpath='{.status.phase}')
[[ "$old_phase" == Released && "$new_phase" == Bound ]]
replica_path=$(docker exec "$NODE" find \
  /var/local/strimzi-ch13-storage-recovery/volumes/broker-3-replacement \
  -type d -name 'orders-0' -print -quit)
[[ -n "$replica_path" ]]
# Broker 3's own view of the replica: its end offset must match the leader.
log_dirs=$(k exec kafka-client -- /opt/kafka/bin/kafka-log-dirs.sh \
  --bootstrap-server "$BOOTSTRAP" --describe --broker-list 3 --topic-list orders \
  | grep -m1 '^{')
replica_offset_lag=$(jq -r '[.brokers[].logDirs[].partitions[] | select(.partition=="orders-0")][0].offsetLag' <<<"$log_dirs")
[[ "$replica_offset_lag" == 0 ]] || {
  echo "The replacement replica of orders-0 is not caught up: offsetLag=$replica_offset_lag" >&2
  echo "$log_dirs" >&2
  exit 1
}
printf 'after pod=%s pod_uid=%s pvc=%s pvc_uid=%s pv=%s pv_phase=%s old_pv_phase=%s node_ids=%s registered_broker_id=3 replica_path=%s replica_offset_lag=%s\n' \
  "$pod" "$new_pod_uid" "$pvc" "$new_pvc_uid" "$new_pv" "$new_phase" \
  "$old_phase" "$new_node_ids" "$replica_path" "$replica_offset_lag"
