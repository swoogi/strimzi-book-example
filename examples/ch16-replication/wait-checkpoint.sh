#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
source "$LAB_DIR/judgements.sh"

upstream=${1:-}
downstream=${2:-$upstream}
[[ "$upstream" =~ ^[0-9]+$ ]] || {
  echo 'Expected a non-negative upstream checkpoint offset.' >&2
  exit 1
}
[[ "$downstream" =~ ^[0-9]+$ ]] || {
  echo 'Expected a non-negative downstream checkpoint offset.' >&2
  exit 1
}
timeout=${CH16_WAIT_SECONDS:-180}
echo "Waiting up to ${timeout}s for three shipping checkpoints at" \
  "upstreamOffset=$upstream and downstreamOffset=$downstream."
deadline=$((SECONDS + timeout))
last='No checkpoint observation yet.'
while (( SECONDS < deadline )); do
  if last=$(bash "$LAB_DIR/inspect.sh" checkpoints 2>&1); then
    if checkpoint_output_has_offsets "$last" "$upstream" "$downstream"; then
      printf '%s\n' "$last"
      echo "Observed checkpoints at upstream=$upstream downstream=$downstream."
      exit 0
    fi
  fi
  sleep 3
done
printf '%s\n' "$last" >&2
echo "Timed out waiting for checkpoints at upstream=$upstream" \
  "downstream=$downstream." >&2
exit 1
