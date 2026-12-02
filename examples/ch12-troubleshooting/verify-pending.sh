#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

pod="$KAFKA_CLUSTER-$NODE_POOL-2"
[[ -s .state/pending-pod.uid ]] || {
  echo 'Missing Pending pod UID checkpoint. Run the documented wait-pending.sh step first.' >&2
  exit 1
}
expected_uid=$(<.state/pending-pod.uid)
pool_json=$(k get kafkanodepool "$NODE_POOL" -o json)
pool_generation=$(jq -r '.metadata.generation' <<<"$pool_json")
pool_observed=$(jq -r '.status.observedGeneration // "none"' <<<"$pool_json")
pool_affinity=$(jq -r '.spec.template.pod.affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution.nodeSelectorTerms[0].matchExpressions[0] | [.key,.operator,.values[0]] | @tsv' <<<"$pool_json")
[[ "$pool_affinity" == $'diagnostics.example.com/kafka\tIn\tenabled' ]] || {
  echo 'KafkaNodePool does not contain the expected required node affinity.' >&2
  exit 1
}
pod_json=$(k get pod "$pod" -o json)
uid=$(jq -r '.metadata.uid' <<<"$pod_json")
phase=$(jq -r '.status.phase // empty' <<<"$pod_json")
scheduled=$(jq -r '.status.conditions[]? | select(.type=="PodScheduled") | .status' <<<"$pod_json")
reason=$(jq -r '.status.conditions[]? | select(.type=="PodScheduled") | .reason' <<<"$pod_json")
[[ "$uid" == "$expected_uid" && "$phase" == Pending && \
   "$scheduled" == False && "$reason" == Unschedulable ]] || {
  echo 'The recorded replacement Pod is no longer unschedulable and Pending.' >&2
  exit 1
}

node_name=$(jq -r '.spec.nodeName // ""' <<<"$pod_json")
restart_count=$(jq -r '[.status.containerStatuses[]?.restartCount] | add // 0' <<<"$pod_json")
last_state_count=$(jq -r '[.status.containerStatuses[]?.lastState | select(length > 0)] | length' <<<"$pod_json")
message=$(jq -r '.status.conditions[] | select(.type=="PodScheduled") | .message' <<<"$pod_json")
[[ -z "$node_name" && "$restart_count" == 0 && "$last_state_count" == 0 ]] || {
  echo 'Pending evidence does not exclude a started or restarted container.' >&2
  exit 1
}
[[ "$message" == *"didn't match Pod's node affinity/selector"* ]] || {
  echo 'PodScheduled condition does not identify the affinity mismatch.' >&2
  exit 1
}
event_message=$(k get events --field-selector involvedObject.uid="$uid",reason=FailedScheduling -o json | \
  jq -r '.items[-1].message // ""')
[[ "$event_message" == *"didn't match Pod's node affinity/selector"* ]] || {
  echo 'FailedScheduling event does not identify the affinity mismatch.' >&2
  exit 1
}
printf 'node_pool_generation=%s node_pool_observedGeneration=%s required_affinity=diagnostics.example.com/kafka:In:enabled pending_pod=%s uid=%s phase=Pending nodeName=none PodScheduled=False reason=Unschedulable restarts=0 lastState=none\n' \
  "$pool_generation" "$pool_observed" "$pod" "$uid"
