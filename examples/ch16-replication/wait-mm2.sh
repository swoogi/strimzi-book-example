#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

echo 'Waiting up to 300s for MM2 Ready, connector RUNNING, and task RUNNING states.'
deadline=$((SECONDS + 300))
last='No status yet.'
while (( SECONDS < deadline )); do
  generation=$(k get kafkamirrormaker2 orders-mirror -o jsonpath='{.metadata.generation}' 2>/dev/null || true)
  observed=$(k get kafkamirrormaker2 orders-mirror -o jsonpath='{.status.observedGeneration}' 2>/dev/null || true)
  ready=$(k get kafkamirrormaker2 orders-mirror -o jsonpath='{range .status.conditions[?(@.type=="Ready")]}{.status}{end}' 2>/dev/null || true)
  pod_ready=$(k get pod -l strimzi.io/name=orders-mirror-mirrormaker2 \
    -o jsonpath='{.items[0].status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || true)
  last=$(k get kafkamirrormaker2 orders-mirror -o jsonpath='{range .status.connectors[*]}{.name}{":"}{.connector.state}{":"}{range .tasks[*]}{.state}{","}{end}{"\n"}{end}' 2>/dev/null || true)
  running=$(printf '%s\n' "$last" | awk -F: '$2=="RUNNING" && $3 ~ /RUNNING/ {count++} END {print count+0}')
  if [[ -n "$generation" && "$generation" == "$observed" && "$ready" == True && "$pod_ready" == True && "$running" -ge 2 ]]; then
    printf '%s\n' "$last"
    echo "MM2 Ready with $running running connector tasks at generation $observed."
    exit 0
  fi
  sleep 5
done
printf 'generation=%s observed=%s ready=%s podReady=%s\n%s\n' "$generation" "$observed" "$ready" "$pod_ready" "$last" >&2
echo 'Timed out waiting for MM2 connector and task readiness.' >&2
exit 1
