#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

side=${1:-}; expected=${2:-}; activity=${3:-}
[[ "$side" == source || "$side" == target ]] || { echo 'Expected source or target.' >&2; exit 1; }
[[ "$expected" =~ ^[0-9]+$ ]] || { echo 'Expected a non-negative committed offset.' >&2; exit 1; }
[[ "$activity" == active || "$activity" == inactive ]] || { echo 'Expected active or inactive.' >&2; exit 1; }
timeout=${CH16_WAIT_SECONDS:-180}
echo "Waiting up to ${timeout}s for group shipping: cluster=$side committed=$expected activity=$activity."
deadline=$((SECONDS + timeout))
last='No observation yet.'
while (( SECONDS < deadline )); do
  if last=$(bash "$LAB_DIR/check-group.sh" "$side" "$expected" "$activity" 2>&1); then
    printf '%s\n' "$last"
    exit 0
  fi
  sleep 3
done
printf '%s\n' "$last" >&2
echo 'Timed out waiting for the consumer group condition.' >&2
exit 1
