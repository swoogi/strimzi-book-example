#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab
[[ -f .state/maintenance-target.tsv ]]
IFS=$'\t' read -r pod_name pvc_name pv_name node_name before_started < .state/maintenance-target.tsv
kubectl --context "$CONTEXT" uncordon "$node_name" >/dev/null
k wait pod "$pod_name" --for=condition=Ready --timeout=300s >/dev/null
after_node=$(k get pod "$pod_name" -o jsonpath='{.spec.nodeName}')
after_pv=$(k get pvc "$pvc_name" -o jsonpath='{.spec.volumeName}')
df_bytes=$(k exec "$pod_name" -- sh -c "df -B1 /var/lib/kafka/data-0 | awk 'NR==2 {print \$2}'")
[[ "$after_node" == "$node_name" && "$after_pv" == "$pv_name" && "$df_bytes" -gt 700000000 ]]
backing_path="/var/local/openebs/rawfile/default-pool/$pv_name/disk.img"
docker exec "$node_name" test -f "$backing_path"
loop_mapping=$(docker exec "$node_name" losetup -j "$backing_path")
[[ -n "$loop_mapping" ]]
bash topic-state.sh 3
bash verify-roundtrip.sh node-recovered-001 recovered
printf 'recovered_node=%s same_pv=%s df_bytes=%s backing_file=%s loop_mapping=%s\n' \
  "$after_node" "$after_pv" "$df_bytes" "$backing_path" "$loop_mapping"
