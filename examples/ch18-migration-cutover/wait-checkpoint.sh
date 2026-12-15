#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

expected=${1:-}; downstream=${2:-$expected}
[[ "$expected" =~ ^[0-9]+$ && "$downstream" =~ ^[0-9]+$ ]] || {
  echo 'Expected non-negative upstream and downstream checkpoint offsets.' >&2; exit 1;
}
timeout=${CH18_WAIT_SECONDS:-180}
echo "Waiting up to ${timeout}s for three shipping checkpoints mapping source next $expected to target next $downstream."
deadline=$((SECONDS + timeout))
last='No checkpoint observation yet.'
while (( SECONDS < deadline )); do
  if last=$(bash "$LAB_DIR/inspect.sh" checkpoints 2>&1); then
    matches=0
    for partition in 0 1 2; do
      prefix="Checkpoint{consumerGroupId=shipping, topicPartition=legacy.orders-$partition, "
      if printf '%s\n' "$last" | grep -F "$prefix" | tail -n 1 |
        grep -F "${prefix}upstreamOffset=$expected, downstreamOffset=$downstream," >/dev/null; then
        matches=$((matches + 1))
      fi
    done
    [[ "$matches" == 3 ]] && {
      printf '%s\n' "$last"
      echo "Observed checkpoint mapping source next $expected to target next $downstream."
      exit 0
    }
  fi
  sleep 3
done
printf '%s\n' "$last" >&2
echo "Timed out waiting for checkpoint mapping source next $expected to target next $downstream." >&2
exit 1
