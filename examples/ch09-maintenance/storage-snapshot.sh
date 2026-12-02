#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

label=${1:?Usage: bash storage-snapshot.sh LABEL}
[[ "$label" =~ ^[a-z0-9-]+$ ]] || exit 2
install -d -m 0700 .state
desired=$(k get kafkanodepool "$NODE_POOL" -o jsonpath='{.spec.storage.volumes[?(@.id==0)].size}')
generation=$(k get kafkanodepool "$NODE_POOL" -o jsonpath='{.metadata.generation}')
observed=$(k get kafkanodepool "$NODE_POOL" -o jsonpath='{.status.observedGeneration}')
[[ "$generation" == "$observed" ]]
printf 'node_pool desired=%s generation=%s observedGeneration=%s\n' "$desired" "$generation" "$observed"

: > ".state/$label-storage.tsv"
: > ".state/$label-storage-pods.tsv"
for pod_id in 0 1 2; do
  pod_name="$KAFKA_CLUSTER-$NODE_POOL-$pod_id"
  pvc_name="data-0-$pod_name"
  pvc_json=$(k get pvc "$pvc_name" -o json)
  requested=$(jq -r '.spec.resources.requests.storage' <<<"$pvc_json")
  capacity=$(jq -r '.status.capacity.storage' <<<"$pvc_json")
  conditions=$(jq -r '[.status.conditions[]? | select(.status=="True") | .type] | if length==0 then "none" else join(",") end' <<<"$pvc_json")
  pv_name=$(jq -r '.spec.volumeName' <<<"$pvc_json")
  node_name=$(k get pod "$pod_name" -o jsonpath='{.spec.nodeName}')
  pod_uid=$(k get pod "$pod_name" -o jsonpath='{.metadata.uid}')
  df_bytes=$(k exec "$pod_name" -- sh -c "df -B1 /var/lib/kafka/data-0 | awk 'NR==2 {print \$2}'")
  [[ "$df_bytes" =~ ^[1-9][0-9]*$ ]] || {
    echo "Invalid mounted filesystem byte count for $pod_name: $df_bytes" >&2
    exit 1
  }
  stats_bytes=$(kubectl --context "$CONTEXT" get --raw "/api/v1/nodes/$node_name/proxy/stats/summary" | \
    jq -r --arg ns "$NAMESPACE" --arg pvc "$pvc_name" \
      '[.pods[] | select(.podRef.namespace==$ns) | .volume[]? | select(.pvcRef.name==$pvc) | .capacityBytes][0] // "unavailable"')
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$pvc_name" "$requested" "$capacity" "$df_bytes" "$stats_bytes" "$pv_name" "$node_name" "$conditions" \
    | tee -a ".state/$label-storage.tsv"
  printf '%s\t%s\n' "$pod_name" "$pod_uid" >> ".state/$label-storage-pods.tsv"
done
