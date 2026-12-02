#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

pod="$KAFKA_CLUSTER-$NODE_POOL-2"
echo "Waiting up to 360s for repeated kafka-container restarts on the 300Mi diagnostic Pod: $pod"
for attempt in $(seq 1 120); do
  pods_json=$(k get pods -l strimzi.io/pool-name="$NODE_POOL" -o json)
  jq -e '.items | type == "array"' <<<"$pods_json" >/dev/null
  observed=$(jq -r --arg pod "$pod" '
    [.items[] | select(.metadata.name == $pod)] |
    if length == 0 then "waiting"
    elif length != 1 then error("Expected one diagnostic Pod")
    else .[0] |
      if ([.spec.containers[] | select(.name == "kafka")] | length) != 1 then
        error("Expected one kafka container")
      elif (.spec.containers[] | select(.name == "kafka") | .resources.limits.memory) != "300Mi" then
        "waiting"
      elif ([.status.containerStatuses[]? | select(.name == "kafka") | .restartCount] | first // 0) >= 3 then
        "ready"
      else "waiting" end
    end
  ' <<<"$pods_json")
  if [[ "$observed" == ready ]]; then
    jq -r --arg pod "$pod" '
      .items[] | select(.metadata.name == $pod) |
      "repeated_restarts pod=\(.metadata.name) uid=\(.metadata.uid) memory_limit=\(.spec.containers[] | select(.name == "kafka") | .resources.limits.memory) restarts=\([.status.containerStatuses[] | select(.name == "kafka") | .restartCount] | first)"
    ' <<<"$pods_json"
    exit 0
  fi
  if (( attempt == 120 )); then
    echo "Timed out waiting for repeated restarts on the 300Mi diagnostic Pod: $pod" >&2
    k get pods -l strimzi.io/pool-name="$NODE_POOL" -o wide >&2
    exit 1
  fi
  sleep 3
done
