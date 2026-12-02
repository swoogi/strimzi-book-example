#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

name=${1:-}
case "$name" in
  mm2-target|target-shipping|target-writer) ;;
  *) echo 'Expected mm2-target, target-shipping, or target-writer.' >&2
     exit 1 ;;
esac
timeout=${CH18_WAIT_SECONDS:-180}
echo "Waiting up to ${timeout}s for KafkaUser $name."
deadline=$((SECONDS + timeout))
last='No observation yet.'
while (( SECONDS < deadline )); do
  path='{.metadata.generation}{" "}{.status.observedGeneration}{" "}'
  path+='{.status.conditions[?(@.type=="Ready")].status}'
  last=$(k get kafkauser "$name" -o "jsonpath=$path" 2>&1) || true
  read -r generation observed ready <<< "$last"
  if [[ "$generation" =~ ^[0-9]+$ && \
    "$generation" == "$observed" && "$ready" == True ]]; then
    echo "KafkaUser $name is Ready at generation $observed."
    exit 0
  fi
  sleep 2
done
printf '%s\n' "$last" >&2
echo "Timed out waiting for KafkaUser $name." >&2
exit 1
