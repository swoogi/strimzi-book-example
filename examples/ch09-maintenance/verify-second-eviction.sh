#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

pod_id=${1:-1}
[[ "$pod_id" =~ ^[0-2]$ ]]
pod_name="$KAFKA_CLUSTER-$NODE_POOL-$pod_id"
node_name=$(k get pod "$pod_name" -o jsonpath='{.spec.nodeName}')
[[ -n "$node_name" ]]
before_uid=$(k get pod "$pod_name" -o jsonpath='{.metadata.uid}')
allowed_before=$(k get pdb "$KAFKA_CLUSTER-kafka" -o jsonpath='{.status.disruptionsAllowed}')
[[ "$allowed_before" == 0 ]] || {
  echo "The PodDisruptionBudget allows $allowed_before disruptions; refusing to cordon a second node and attempt an eviction." >&2
  exit 1
}
output_file=$(mktemp)
trap 'rm -f -- "$output_file"' EXIT
if kubectl --context "$CONTEXT" drain "$node_name" \
    --pod-selector="strimzi.io/pod-name=$pod_name" \
    --ignore-daemonsets --delete-emptydir-data --timeout=15s >"$output_file" 2>&1; then
  drain_exit=0
else
  drain_exit=$?
fi
cat "$output_file"
kubectl --context "$CONTEXT" uncordon "$node_name" >/dev/null
[[ "$drain_exit" -ne 0 ]] || {
  echo 'The second Kafka Pod eviction unexpectedly succeeded.' >&2
  exit 1
}
grep -Ei 'disruption budget' "$output_file" >/dev/null || {
  echo 'The failed eviction did not identify the PodDisruptionBudget.' >&2
  exit 1
}
allowed=$(k get pdb "$KAFKA_CLUSTER-kafka" -o jsonpath='{.status.disruptionsAllowed}')
[[ "$allowed" == 0 ]]
after_snapshot=$(k get pod "$pod_name" -o json | jq -r \
  '[.metadata.uid,(.metadata.deletionTimestamp // "none"),([.status.conditions[]? | select(.type=="Ready" and .status=="True")]|length)] | @tsv')
IFS=$'\t' read -r after_uid deletion_timestamp ready_conditions <<<"$after_snapshot"
[[ "$after_uid" == "$before_uid" && "$deletion_timestamp" == none && "$ready_conditions" -eq 1 ]]
printf 'second_eviction_exit=%s pdb_disruptions_allowed=%s node_uncordoned=%s\n' \
  "$drain_exit" "$allowed" "$node_name"
