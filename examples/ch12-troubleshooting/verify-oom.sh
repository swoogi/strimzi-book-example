#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

pod="$KAFKA_CLUSTER-$NODE_POOL-2"
pod_json=$(k get pod "$pod" -o json)
restarts=$(jq -r '[.status.containerStatuses[]? | select(.name=="kafka") | .restartCount] | add // 0' <<<"$pod_json")
last_reason=$(jq -r '[.status.containerStatuses[]? | select(.name=="kafka") | .lastState.terminated.reason // empty] | first // ""' <<<"$pod_json")
exit_code=$(jq -r '[.status.containerStatuses[]? | select(.name=="kafka") | .lastState.terminated.exitCode // empty] | first // ""' <<<"$pod_json")
[[ "$restarts" -ge 3 && "$last_reason" == OOMKilled && "$exit_code" == 137 ]] || {
  echo "The kafka container did not show repeated OOMKilled terminations: restarts=$restarts reason=$last_reason exit_code=$exit_code" >&2
  exit 1
}

memory_limit=$(jq -r '.spec.containers[] | select(.name=="kafka") | .resources.limits.memory' <<<"$pod_json")
[[ "$memory_limit" == 300Mi ]] || {
  echo "Unexpected memory limit on the failing Pod: $memory_limit" >&2
  exit 1
}
current_state=$(jq -r '[.status.containerStatuses[]? | select(.name=="kafka") | (.state.waiting.reason // (.state | keys[0]))] | first' <<<"$pod_json")
previous_logs=$(k logs "$pod" -c kafka --previous)
previous_oom_errors=$(grep -c 'OutOfMemoryError' <<<"$previous_logs" || true)
stable_restarts=$(k get pods -l strimzi.io/pool-name=stable -o json | \
  jq '[.items[].status.containerStatuses[]?.restartCount] | add // 0')
stable_ready=$(k get pods -l strimzi.io/pool-name=stable -o json | \
  jq '[.items[] | select(any(.status.conditions[]?; .type=="Ready" and .status=="True"))] | length')
[[ "$stable_restarts" == 0 && "$stable_ready" == 2 ]] || {
  echo "The other Kafka Pods were affected: restarts=$stable_restarts ready=$stable_ready" >&2
  exit 1
}
isr_size=$(k exec kafka-client -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$BOOTSTRAP" --describe --topic "$TOPIC" | \
  sed -n 's/.*Isr: \([^[:space:]]*\).*/\1/p' | awk -F, '{print NF}')
kafka_condition=$(k get kafka "$KAFKA_CLUSTER" -o jsonpath='{.status.conditions[0].type}')
mkdir -p .state
k get pod "$pod" -o jsonpath='{.metadata.uid}' >.state/oom-pod.uid
printf 'oom_pod=%s restarts=%s lastState=%s exit_code=%s state=%s memory_limit=%s previous_log_OutOfMemoryError=%s\nstable_pod_restarts=%s orders_isr=%s kafka_condition=%s\n' \
  "$pod" "$restarts" "$last_reason" "$exit_code" "$current_state" "$memory_limit" "$previous_oom_errors" \
  "$stable_restarts" "$isr_size" "$kafka_condition"
