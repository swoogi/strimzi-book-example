#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

mode=${1:-full}
[[ "$mode" == source || "$mode" == full ]] || { echo 'Usage: bash wait-mm2.sh [source|full]' >&2; exit 1; }
echo "Waiting up to 300s for MM2 Ready and $mode connector task readiness."
deadline=$((SECONDS + 300))
last='No status yet.'
while (( SECONDS < deadline )); do
  generation=$(k get kafkamirrormaker2 orders-mirror -o jsonpath='{.metadata.generation}' 2>/dev/null || true)
  observed=$(k get kafkamirrormaker2 orders-mirror -o jsonpath='{.status.observedGeneration}' 2>/dev/null || true)
  ready=$(k get kafkamirrormaker2 orders-mirror -o jsonpath='{range .status.conditions[?(@.type=="Ready")]}{.status}{end}' 2>/dev/null || true)
  pod_ready=$(k get pod -l strimzi.io/name=orders-mirror-mirrormaker2 \
    -o jsonpath='{.items[0].status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || true)
  last=$(k get kafkamirrormaker2 orders-mirror -o jsonpath='{range .status.connectors[*]}{.name}{":"}{.connector.state}{":"}{range .tasks[*]}{.state}{","}{end}{"\n"}{end}' 2>/dev/null || true)
  connectors=$(printf '%s\n' "$last" | awk -F: '$2=="RUNNING" {count++} END {print count+0}')
  tasks=$(printf '%s\n' "$last" | awk -F: '$3 ~ /RUNNING/ {count++} END {print count+0}')
  required_tasks=2; [[ "$mode" == source ]] && required_tasks=1
  if [[ -n "$generation" && "$generation" == "$observed" && "$ready" == True && "$pod_ready" == True && "$connectors" -ge 2 && "$tasks" -ge "$required_tasks" ]]; then
    printf '%s\n' "$last"
    echo "MM2 Ready with $connectors connectors and $tasks running task sets at generation $observed."
    exit 0
  fi
  sleep 5
done
printf 'generation=%s observed=%s ready=%s podReady=%s\n%s\n' "$generation" "$observed" "$ready" "$pod_ready" "$last" >&2
echo 'Timed out waiting for MM2 connector and task readiness.' >&2
exit 1
