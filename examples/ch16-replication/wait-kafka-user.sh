#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

name=${1:-}
[[ "$name" == mm2-target ]] || { echo 'Usage: bash wait-kafka-user.sh mm2-target' >&2; exit 1; }
timeout=${CH16_WAIT_SECONDS:-180}
echo "Waiting up to ${timeout}s for KafkaUser $name to reconcile its current generation."
deadline=$((SECONDS + timeout))
last='No observation yet.'
while (( SECONDS < deadline )); do
  last=$(k get kafkauser "$name" -o jsonpath='{.metadata.generation}{" "}{.status.observedGeneration}{" "}{.status.conditions[?(@.type=="Ready")].status}' 2>&1) || true
  read -r generation observed ready <<< "$last"
  if [[ "$generation" =~ ^[0-9]+$ && "$generation" == "$observed" && "$ready" == True ]]; then
    echo "KafkaUser $name is Ready at observedGeneration=$observed."
    exit 0
  fi
  sleep 2
done
printf '%s\n' "$last" >&2
echo "Timed out waiting for KafkaUser $name reconciliation." >&2
exit 1
