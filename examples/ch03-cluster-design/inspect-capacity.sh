#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
export KUBECONFIG="$PWD/.kubeconfig"
context=kind-strimzi-ch03-design
command -v kubectl >/dev/null || { echo 'Required command not found: kubectl' >&2; exit 1; }
[[ -f "$KUBECONFIG" ]] || { echo 'Lab kubeconfig not found. Complete prepare.sh first.' >&2; exit 1; }
k() { kubectl --context "$context" --request-timeout=30s -n kafka "$@"; }
trap 'echo "Inspection failed. Check the lab resources and connection; no resources were changed." >&2' ERR

echo 'Comparing broker PVC requests with the mounted filesystem (read-only).'
pods=$(k get pods -l 'strimzi.io/cluster=commerce-kafka,strimzi.io/pool-name=brokers' \
  -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')
[[ -n "$pods" ]] || { echo 'No broker Pods found.' >&2; exit 1; }
while IFS= read -r pod; do
  pvc=$(k get pod "$pod" -o jsonpath='{.spec.volumes[?(@.name=="data-0")].persistentVolumeClaim.claimName}')
  printf '\nPod: %s | PVC: %s\n' "$pod" "$pvc"
  k get pvc "$pvc" -o jsonpath='request: {.spec.resources.requests.storage}{" | status capacity: "}{.status.capacity.storage}{"\n"}'
  k exec "$pod" -c kafka -- df -h /var/lib/kafka/data-0
  k exec "$pod" -c kafka -- du -sh /var/lib/kafka/data-0
done <<< "$pods"
echo 'local-path reports the kind node filesystem; 5Gi is not a per-PVC filesystem quota here.'
