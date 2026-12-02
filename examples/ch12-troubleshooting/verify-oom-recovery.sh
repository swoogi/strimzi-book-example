#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

pod="$KAFKA_CLUSTER-$NODE_POOL-2"
[[ -f .state/oom-pod.uid ]] || {
  echo 'Missing OOM Pod UID checkpoint.' >&2
  exit 1
}
uid_before=$(<.state/oom-pod.uid)
k wait pod/"$pod" --for=condition=Ready --timeout=300s >/dev/null
k wait kafka/"$KAFKA_CLUSTER" --for=condition=Ready --timeout=300s >/dev/null
pod_json=$(k get pod "$pod" -o json)
uid_after=$(jq -r '.metadata.uid' <<<"$pod_json")
memory_limit=$(jq -r '.spec.containers[] | select(.name=="kafka") | .resources.limits.memory' <<<"$pod_json")
restarts=$(jq -r '[.status.containerStatuses[]? | select(.name=="kafka") | .restartCount] | add // 0' <<<"$pod_json")
[[ "$memory_limit" == 640Mi && "$restarts" == 0 ]] || {
  echo "The recovered Pod does not have the restored limit or still restarts: limit=$memory_limit restarts=$restarts" >&2
  exit 1
}
isr_size=$(k exec kafka-client -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$BOOTSTRAP" --describe --topic "$TOPIC" | \
  sed -n 's/.*Isr: \([^[:space:]]*\).*/\1/p' | awk -F, '{print NF}')
[[ "$isr_size" == 2 ]] || {
  echo "Expected ISR 2 for orders after recovery, found $isr_size." >&2
  exit 1
}
printf 'oom_recovery pod=%s uid_before=%s uid_after=%s memory_limit=%s restarts=%s kafka_ready=True orders_isr=%s\n' \
  "$pod" "$uid_before" "$uid_after" "$memory_limit" "$restarts" "$isr_size"
