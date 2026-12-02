#!/usr/bin/env bash
set -Eeuo pipefail

before_uid=${1:?Usage: bash wait-pending.sh ORIGINAL_POD_UID}
cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

pod="$KAFKA_CLUSTER-$NODE_POOL-2"
echo "Waiting up to 180s for a new $pod UID with phase=Pending and PodScheduled=False (Unschedulable)."
deadline=$((SECONDS + 180))
while (( SECONDS < deadline )); do
  pod_json=$(k get pod "$pod" --ignore-not-found --request-timeout=10s -o json)
  uid=$(jq -r --arg before "$before_uid" '
    select(.metadata.uid != $before and .status.phase == "Pending") |
    select(any(.status.conditions[]?;
      .type == "PodScheduled" and .status == "False" and .reason == "Unschedulable")) |
    .metadata.uid // empty
  ' <<<"$pod_json")
  if [[ -n "$uid" ]]; then
    printf '%s\n' "$uid" >.state/pending-pod.uid
    printf 'pending_pod=%s uid_before=%s uid_after=%s phase=Pending PodScheduled=False reason=Unschedulable\n' \
      "$pod" "$before_uid" "$uid"
    exit 0
  fi
  sleep 2
done
echo "Timed out waiting for a new unschedulable Pending Pod: $pod" >&2
k get pod "$pod" --ignore-not-found --request-timeout=10s -o wide >&2 || true
exit 1
