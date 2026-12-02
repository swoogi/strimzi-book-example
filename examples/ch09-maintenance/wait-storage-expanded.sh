#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

before_label=${1:-before}
[[ -f ".state/$before_label-storage.tsv" && -f ".state/$before_label-storage-pods.tsv" ]]
[[ $(wc -l < ".state/$before_label-storage.tsv") -eq 3 ]]
for pod_id in 0 1 2; do
  expected_pvc="data-0-$KAFKA_CLUSTER-$NODE_POOL-$pod_id"
  matching_rows=$(awk -F'\t' -v pvc="$expected_pvc" \
    '$1==pvc && $4 ~ /^[1-9][0-9]*$/ {count++} END {print count+0}' \
    ".state/$before_label-storage.tsv")
  [[ "$matching_rows" -eq 1 ]] || {
    echo "The baseline has no unique positive df value for $expected_pvc." >&2
    exit 1
  }
done
deadline=$((SECONDS + 600))
while (( SECONDS < deadline )); do
  ready=1
  for pod_id in 0 1 2; do
    pod_name="$KAFKA_CLUSTER-$NODE_POOL-$pod_id"
    pvc_name="data-0-$pod_name"
    pvc_line=$(k get pvc "$pvc_name" -o json | jq -r \
      '[.spec.resources.requests.storage,.status.capacity.storage,([.status.conditions[]? | select(.status=="True")]|length)] | @tsv')
    IFS=$'\t' read -r requested capacity active_conditions <<<"$pvc_line"
    if [[ "$requested" != 768Mi || "$capacity" != 768Mi || "$active_conditions" -ne 0 ]]; then
      ready=0
      continue
    fi
    if ! df_bytes=$(k exec "$pod_name" -- sh -c "df -B1 /var/lib/kafka/data-0 | awk 'NR==2 {print \$2}'" 2>/dev/null); then
      ready=0
      continue
    fi
    before_df=$(awk -F'\t' -v pvc="$pvc_name" '$1==pvc {print $4}' ".state/$before_label-storage.tsv")
    [[ "$before_df" =~ ^[1-9][0-9]*$ ]] || {
      echo "Invalid baseline df value for $pvc_name: $before_df" >&2
      exit 1
    }
    [[ "$df_bytes" =~ ^[0-9]+$ && "$df_bytes" -gt "$before_df" ]] || ready=0
  done
  if [[ "$ready" -eq 1 ]]; then
    nodepool_generation=$(k get kafkanodepool "$NODE_POOL" -o jsonpath='{.metadata.generation}')
    nodepool_observed=$(k get kafkanodepool "$NODE_POOL" -o jsonpath='{.status.observedGeneration}')
    [[ "$nodepool_generation" == "$nodepool_observed" ]] && break
  fi
  sleep 3
done
[[ "$ready" -eq 1 && "$nodepool_generation" == "$nodepool_observed" ]] || {
  echo 'Timed out waiting for PVC and mounted filesystem expansion.' >&2
  k get pvc >&2 || true
  exit 1
}

generation=$(k get kafka "$KAFKA_CLUSTER" -o jsonpath='{.metadata.generation}')
bash wait-kafka.sh "$generation" >/dev/null
bash topic-state.sh 3 >/dev/null
k get pods -l "strimzi.io/cluster=$KAFKA_CLUSTER,strimzi.io/pool-name=$NODE_POOL" \
  -o json | jq -r '.items | sort_by(.metadata.name)[] | [.metadata.name,.metadata.uid] | @tsv' \
  > .state/after-expand-storage-pods.tsv
changed=$(join -t $'\t' -j 1 ".state/$before_label-storage-pods.tsv" .state/after-expand-storage-pods.tsv | \
  awk -F'\t' '$2 != $3 {count++} END {print count+0}')
events=$(k get events --field-selector reason=FileSystemResizeSuccessful -o json | jq -r \
  '[.items[] | select(.involvedObject.name | startswith("commerce-kafka-maintenance-"))] | length')
printf 'expanded nodePool=%s generation=%s changed_pod_uids=%s filesystem_resize_success_events=%s\n' \
  "$NODE_POOL" "$nodepool_generation" "$changed" "$events"
bash verify-roundtrip.sh storage-expanded-001 storage-expanded
