#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
export KUBECONFIG="$PWD/.kubeconfig"
context=kind-strimzi-ch03-design
baseline=.deletion-baseline.tsv
command -v kubectl >/dev/null || { echo 'Required command not found: kubectl' >&2; exit 1; }
[[ -f "$KUBECONFIG" ]] || { echo 'Lab kubeconfig not found.' >&2; exit 1; }
[[ ! -e "$baseline" && ! -L "$baseline" ]] || { echo 'Deletion baseline already exists. Complete or reset the lab before recording another.' >&2; exit 1; }
k() { kubectl --context "$context" --request-timeout=30s "$@"; }
temporary=$(mktemp)
trap 'rm -f -- "$temporary"' EXIT

for pool in controllers brokers; do
  pvcs=$(k -n kafka get pvc -l "strimzi.io/pool-name=$pool" -o name)
  [[ $(awk 'END {print NR}' <<< "$pvcs") == 3 ]] || { echo "Expected three PVCs for $pool." >&2; exit 1; }
  while IFS= read -r pvc_ref; do
    pvc=${pvc_ref#persistentvolumeclaim/}
    pv=$(k -n kafka get pvc "$pvc" -o jsonpath='{.spec.volumeName}')
    [[ -n "$pv" ]] || { echo "PVC is not bound to a PV: $pvc" >&2; exit 1; }
    path=$(k get pv "$pv" -o jsonpath='{.spec.hostPath.path}')
    [[ -n "$path" ]] || { echo "PV hostPath is empty: $pv" >&2; exit 1; }
    printf '%s\t%s\t%s\t%s\n' "$pool" "$pvc" "$pv" "$path" >> "$temporary"
  done <<< "$pvcs"
done
mv -- "$temporary" "$baseline"
trap - EXIT
echo 'Recorded six PVC, PV, and kind node paths for the deletion comparison:'
cat "$baseline"
echo 'This local state file contains resource names and paths, not credentials.'
