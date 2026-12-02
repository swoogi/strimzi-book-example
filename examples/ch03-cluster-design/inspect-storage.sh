#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
export KUBECONFIG="$PWD/.kubeconfig"
context=kind-strimzi-ch03-design
node=strimzi-ch03-design-control-plane
for tool in docker kubectl; do
  command -v "$tool" >/dev/null || { echo "Required command not found: $tool" >&2; exit 1; }
done
[[ -f "$KUBECONFIG" ]] || { echo 'Lab kubeconfig not found. Complete prepare.sh first.' >&2; exit 1; }
k() { kubectl --context "$context" --request-timeout=30s "$@"; }
trap 'echo "Inspection failed. Check the lab resources and connection; no resources were changed." >&2' ERR

echo 'Tracing data-0 from Kafka Pods to PVCs, PVs, and the kind node path (read-only).'
pods=$(k -n kafka get pods \
  -l 'strimzi.io/cluster=commerce-kafka,strimzi.io/pool-name' \
  -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')
[[ -n "$pods" ]] || { echo 'No Kafka Pods found.' >&2; exit 1; }
while IFS= read -r pod; do
  pvc=$(k -n kafka get pod "$pod" -o jsonpath='{.spec.volumes[?(@.name=="data-0")].persistentVolumeClaim.claimName}')
  [[ -n "$pvc" ]] || { echo "Missing data-0 PVC reference: $pod" >&2; exit 1; }
  pv=$(k -n kafka get pvc "$pvc" -o jsonpath='{.spec.volumeName}')
  [[ -n "$pv" ]] || { echo "PVC is not bound to a PV: $pvc" >&2; exit 1; }
  claim=$(k get pv "$pv" -o jsonpath='{.spec.claimRef.namespace}/{.spec.claimRef.name}')
  [[ "$claim" == "kafka/$pvc" ]] || { echo "PV claim reference does not match PVC: $pv" >&2; exit 1; }
  path=$(k get pv "$pv" -o jsonpath='{.spec.hostPath.path}')
  [[ -n "$path" ]] || { echo "PV hostPath is empty: $pv" >&2; exit 1; }
  request=$(k -n kafka get pvc "$pvc" -o jsonpath='{.spec.resources.requests.storage}')
  capacity=$(k get pv "$pv" -o jsonpath='{.spec.capacity.storage}')
  all_files=$(docker exec "$node" find "$path" -type f -print)
  files=$(sed -n '1,4p' <<< "$all_files")
  printf '\nPod: %s\ndata-0 claim: %s\nPV: %s\nPV claimRef: %s\nPVC request / PV capacity: %s / %s\nkind node path: %s\nFiles (first four):\n%s\n' \
    "$pod" "$pvc" "$pv" "$claim" "$request" "$capacity" "$path" "${files:-<none>}"
done <<< "$pods"
echo
echo 'The path is inside the kind node container; it is not a direct macOS host path.'
