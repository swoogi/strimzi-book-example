#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

side=${1:-}
expected=${2:-}
[[ "$side" == source || "$side" == target ]] || { echo 'Expected source or target.' >&2; exit 1; }
[[ "$expected" =~ ^[0-9]+$ ]] || { echo 'Expected a non-negative end offset.' >&2; exit 1; }
timeout=${CH16_WAIT_SECONDS:-240}
echo "Waiting up to ${timeout}s for all $side topic partitions to reach end offset $expected."
deadline=$((SECONDS + timeout))
last='No observation yet.'
while (( SECONDS < deadline )); do
  if last=$(bash "$LAB_DIR/inspect.sh" ends "$side" 2>&1); then
    matches=$(printf '%s\n' "$last" | awk -F: -v n="$expected" '$1 ~ /^(orders|legacy.orders)$/ && $2 ~ /^[0-2]$/ && $3 == n {count++} END {print count+0}')
    if [[ "$matches" == 3 ]]; then
      printf '%s\n' "$last"
      echo "All $side partitions reached end offset $expected."
      exit 0
    fi
  fi
  sleep 3
done
printf '%s\n' "$last" >&2
echo "Timed out waiting for $side end offsets $expected." >&2
exit 1
