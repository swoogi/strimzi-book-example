#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab
bash verify-state.sh 8 8 3 .state/orders-through-enospc.jsonl

pvc=data-0-commerce-kafka-brokers-3
pod=commerce-kafka-brokers-3
old_pv=$(k get pvc "$pvc" -o jsonpath='{.spec.volumeName}')
old_pvc_uid=$(k get pvc "$pvc" -o jsonpath='{.metadata.uid}')
old_pod_uid=$(k get pod "$pod" -o jsonpath='{.metadata.uid}')
node_ids=$(k get kafkanodepool brokers -o jsonpath='{.status.nodeIds}')
reclaim=$(kubectl --context "$CONTEXT" get pv "$old_pv" \
  -o jsonpath='{.spec.persistentVolumeReclaimPolicy}')
[[ "$old_pv" == ch13-broker-3 && "$reclaim" == Retain ]]
printf '%s\n' "$old_pvc_uid" > .state/broker-3-pvc-before.uid
printf '%s\n' "$old_pod_uid" > .state/broker-3-pod-before.uid
printf '%s\n' "$node_ids" > .state/broker-node-ids-before.txt
printf 'before pod=%s pod_uid=%s pvc=%s pvc_uid=%s pv=%s reclaim=%s node_ids=%s\n' \
  "$pod" "$old_pod_uid" "$pvc" "$old_pvc_uid" "$old_pv" "$reclaim" "$node_ids"
