#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

expected=${1:-}
[[ "$expected" == 0 || "$expected" == 1 ]] || { echo 'Usage: bash wait-mm2-scaled.sh 0|1' >&2; exit 1; }
timeout=${CH16_WAIT_SECONDS:-180}
echo "Waiting up to ${timeout}s for MM2 pod count=$expected."
deadline=$((SECONDS + timeout))
while (( SECONDS < deadline )); do
  count=$(k get pods -l strimzi.io/name=orders-mirror-mirrormaker2 --no-headers 2>/dev/null | wc -l | tr -d ' ')
  [[ "$count" == "$expected" ]] && { echo "MM2 pod count is $expected."; exit 0; }
  sleep 2
done
echo "Timed out waiting for MM2 pod count=$expected; observed ${count:-unknown}." >&2
exit 1
