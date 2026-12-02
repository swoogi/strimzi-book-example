#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
export KUBECONFIG="$PWD/.kubeconfig"
context=kind-strimzi-ch03-design
node=strimzi-ch03-design-control-plane
baseline=.deletion-baseline.tsv
for tool in awk docker kubectl sort; do
  command -v "$tool" >/dev/null || { echo "Required command not found: $tool" >&2; exit 1; }
done
[[ -f "$KUBECONFIG" ]] || { echo 'Lab kubeconfig not found.' >&2; exit 1; }
[[ -f "$baseline" && ! -L "$baseline" ]] || { echo 'Deletion baseline not found. Run record-deletion-baseline.sh before deleting resources.' >&2; exit 1; }
k() { kubectl --context "$context" --request-timeout=30s "$@"; }
trap 'echo "Inspection failed. Check the deletion state; no resources were changed." >&2' ERR
docker exec "$node" true

controllers=$(k -n kafka get pvc -l strimzi.io/pool-name=controllers -o name)
[[ -z "$controllers" ]] || { printf 'Controller PVCs unexpectedly remain:\n%s\n' "$controllers" >&2; exit 1; }
echo 'Controller PVCs: none (deleteClaim=true).'
while IFS=$'\t' read -r pool _ pv path; do
  [[ "$pool" == controllers ]] || continue
  deadline=$((SECONDS + 180))
  while (( SECONDS < deadline )); do
    remaining=$(k get pv "$pv" --ignore-not-found -o name)
    if [[ -z "$remaining" ]] && ! docker exec "$node" test -e "$path"; then
      break
    fi
    sleep 2
  done
  remaining=$(k get pv "$pv" --ignore-not-found -o name)
  [[ -z "$remaining" ]] || { echo "Controller PV still remains after 180 seconds: $pv" >&2; exit 1; }
  if docker exec "$node" test -e "$path"; then
    echo "Controller backing path still remains after 180 seconds: $path" >&2
    exit 1
  fi
  printf 'Deleted controller PV and path: %s | %s\n' "$pv" "$path"
done < "$baseline"
broker_pvcs=$(k -n kafka get pvc -l strimzi.io/pool-name=brokers -o name)
broker_count=$(awk 'NF {count++} END {print count+0}' <<< "$broker_pvcs")
[[ "$broker_count" == 3 ]] || { printf 'Expected three retained broker PVCs:\n%s\n' "$broker_pvcs" >&2; exit 1; }
printf 'Retained broker PVCs (deleteClaim=false):\n%s\n' "$broker_pvcs"
while IFS= read -r pvc_ref; do
  pvc=${pvc_ref#persistentvolumeclaim/}
  pv=$(k -n kafka get pvc "$pvc" -o jsonpath='{.spec.volumeName}')
  [[ -n "$pv" ]] || { echo "Retained PVC is not bound to a PV: $pvc" >&2; exit 1; }
  path=$(k get pv "$pv" -o jsonpath='{.spec.hostPath.path}')
  [[ -n "$path" ]] || { echo "PV hostPath is empty: $pv" >&2; exit 1; }
  files=$(docker exec "$node" find "$path" -type f -print)
  [[ -n "$files" ]] || { echo "No retained files found for $pvc at $path" >&2; exit 1; }
  count=$(awk 'END {print NR}' <<< "$files")
  orders=$(awk '/\/orders-0\// {print; found++; if (found == 4) exit}' <<< "$files")
  records=$(docker exec "$node" grep -aRohE 'order-00[1-3]:created' "$path")
  records=$(printf '%s\n' "$records" | sort -u)
  expected_records=$'order-001:created\norder-002:created\norder-003:created'
  printf '\nPVC: %s\nPV: %s\nkind node path: %s\nfile count: %s\norders-0 files (first four):\n%s\n' \
    "$pvc" "$pv" "$path" "$count" "${orders:-<none>}"
  [[ -n "$orders" ]] || { echo "No retained orders-0 files found for $pvc" >&2; exit 1; }
  [[ "$records" == "$expected_records" ]] || {
    printf 'Retained order record tokens did not match for %s:\n%s\n' "$pvc" "$records" >&2
    exit 1
  }
  printf 'Retained order record tokens:\n%s\n' "$records"
done <<< "$broker_pvcs"
echo 'Retention verified at the resource and file levels. Kafka recovery was not tested.'
