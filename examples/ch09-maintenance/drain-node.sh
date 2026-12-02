#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

pod_id=${1:-2}
[[ "$pod_id" =~ ^[0-2]$ ]]
pod_name="$KAFKA_CLUSTER-$NODE_POOL-$pod_id"
pvc_name="data-0-$pod_name"
node_name=$(k get pod "$pod_name" -o jsonpath='{.spec.nodeName}')
pv_name=$(k get pvc "$pvc_name" -o jsonpath='{.spec.volumeName}')
pv_node=$(kubectl --context "$CONTEXT" get pv "$pv_name" -o jsonpath='{.spec.nodeAffinity.required.nodeSelectorTerms[0].matchExpressions[0].values[0]}')
[[ "$node_name" == "$pv_node" ]]
node_started=$(docker inspect -f '{{.State.StartedAt}}' "$node_name")
printf '%s\t%s\t%s\t%s\t%s\n' "$pod_name" "$pvc_name" "$pv_name" "$node_name" "$node_started" \
  > .state/maintenance-target.tsv
printf 'target_pod=%s node=%s pvc=%s pv=%s node_started=%s\n' \
  "$pod_name" "$node_name" "$pvc_name" "$pv_name" "$node_started"

kubectl --context "$CONTEXT" drain "$node_name" \
  --ignore-daemonsets --delete-emptydir-data --timeout=90s
deadline=$((SECONDS + 120))
while (( SECONDS < deadline )); do
  pod_json=$(k get pod "$pod_name" --ignore-not-found -o json)
  if [[ -n "$pod_json" ]]; then
    snapshot=$(jq -r '[.status.phase,(.spec.nodeName // "none")] | @tsv' <<<"$pod_json")
  else
    snapshot=Absent
  fi
  [[ "$snapshot" == $'Pending\tnone' ]] && break
  sleep 2
done
[[ "$snapshot" == $'Pending\tnone' ]] || {
  echo "Expected $pod_name to remain Pending after drain: $snapshot" >&2
  exit 1
}
events=$(k get events --field-selector "involvedObject.name=$pod_name" -o json | jq -r \
  '[.items[] | select(.reason=="FailedScheduling") | .message] | join("\n")')
[[ "$events" == *"PersistentVolume's node affinity"* ]] || {
  echo 'FailedScheduling did not report the expected PV node affinity constraint.' >&2
  printf '%s\n' "$events" >&2
  exit 1
}
printf 'after_drain phase=Pending scheduled_node=none\n'
bash topic-state.sh 2
bash verify-roundtrip.sh node-drain-001 degraded
