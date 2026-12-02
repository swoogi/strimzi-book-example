#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab
label=${1:?Usage: bash record-traffic-state.sh LABEL}
[[ "$label" =~ ^[a-z0-9][a-z0-9-]*$ ]] || {
  echo 'Label must contain lowercase letters, numbers, and hyphens.' >&2
  exit 1
}
state_dir=".state/traffic-$label"
if [[ -e "$state_dir" ]]; then
  echo "Traffic state already exists: $state_dir" >&2
  exit 1
fi
mkdir -p "$state_dir"

producer_pod=$(k get pods -l app=diagnostic-producer --field-selector=status.phase=Running \
  --sort-by=.metadata.creationTimestamp -o name | tail -1)
consumer_pod=$(k get pods -l app=diagnostic-consumer --field-selector=status.phase=Running \
  --sort-by=.metadata.creationTimestamp -o name | tail -1)
[[ -n "$producer_pod" && -n "$consumer_pod" ]] || {
  echo 'Traffic pods are not running.' >&2
  exit 1
}
k logs "$producer_pod" >"$state_dir/producer.log"
k logs "$consumer_pod" >"$state_dir/consumer.log"
awk -F'|' '$1=="ACK" {print $2"|"$4}' "$state_dir/producer.log" | sort >"$state_dir/acked.tsv"
awk -F'|' '$1=="RETRY" {print $2"|"$3}' "$state_dir/producer.log" | sort >"$state_dir/retried.tsv"
awk -F'|' '$1=="CONSUMED" && $3 ~ /^\{/ {print $3}' "$state_dir/consumer.log" | \
  jq -Rr 'fromjson | .event_id + "|" + (tojson)' | sort >"$state_dir/consumed.tsv"
k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" >"$state_dir/end-offsets.txt"
k exec kafka-client -- /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server "$BOOTSTRAP" --describe --group diagnostic-observer >"$state_dir/group.txt"
printf 'traffic_state=%s acknowledged=%s consumed=%s retries=%s end_offset=%s\n' \
  "$label" \
  "$(wc -l <"$state_dir/acked.tsv" | tr -d ' ')" \
  "$(wc -l <"$state_dir/consumed.tsv" | tr -d ' ')" \
  "$(wc -l <"$state_dir/retried.tsv" | tr -d ' ')" \
  "$(awk -F: '$1=="orders" && $2==0 {print $3}' "$state_dir/end-offsets.txt")"
