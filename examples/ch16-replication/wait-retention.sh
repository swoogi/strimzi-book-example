#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

expected=${1:-}
[[ "$expected" =~ ^[0-9]+$ ]] || { echo 'Expected retention.ms as an integer.' >&2; exit 1; }
echo "Waiting up to 180s for target legacy.orders retention.ms=$expected."
deadline=$((SECONDS + 180))
last='No observation yet.'
while (( SECONDS < deadline )); do
  if last=$(bash "$LAB_DIR/inspect.sh" configs target 2>&1) && \
     printf '%s\n' "$last" | grep -Eq "(^|[, ])retention.ms=$expected([, ]|$)"; then
    printf '%s\n' "$last"
    echo "Target retention.ms reached $expected."
    exit 0
  fi
  sleep 3
done
printf '%s\n' "$last" >&2
echo 'Timed out waiting for target topic configuration synchronization.' >&2
exit 1
