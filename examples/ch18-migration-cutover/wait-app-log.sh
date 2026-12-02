#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

deployment=${1:-}; pattern=${2:-}
[[ "$deployment" == source-producer || "$deployment" == source-consumer ]] || {
  echo 'Usage: bash wait-app-log.sh source-producer|source-consumer PATTERN' >&2; exit 1;
}
[[ -n "$pattern" ]] || { echo 'A fixed log pattern is required.' >&2; exit 1; }
timeout=${CH18_WAIT_SECONDS:-180}
echo "Waiting up to ${timeout}s for $deployment log: $pattern"
deadline=$((SECONDS + timeout)); last='Pod or log not ready.'
while (( SECONDS < deadline )); do
  if last=$(k logs deployment/"$deployment" --tail=200 2>&1) && printf '%s\n' "$last" | grep -Fq "$pattern"; then
    printf '%s\n' "$last"
    echo "Observed $deployment log pattern."
    exit 0
  fi
  sleep 2
done
printf '%s\n' "$last" >&2
echo "Timed out waiting for $deployment log pattern." >&2
exit 1
