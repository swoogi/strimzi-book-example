#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab
event_id=${1:?Usage: bash verify-large-message.sh EVENT_ID BEFORE_OFFSET EXPECTED_COUNT}
before=${2:?Usage: bash verify-large-message.sh EVENT_ID BEFORE_OFFSET EXPECTED_COUNT}
expected=${3:?Usage: bash verify-large-message.sh EVENT_ID BEFORE_OFFSET EXPECTED_COUNT}
[[ "$before" =~ ^[0-9]+$ && "$expected" =~ ^[01]$ ]] || {
  echo 'BEFORE_OFFSET must be non-negative and EXPECTED_COUNT must be 0 or 1.' >&2
  exit 1
}

after=$(k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server "$BOOTSTRAP" --topic priority-orders | \
  awk -F: '$1=="priority-orders" && $2==0 {print $3}')
expected_after=$((before + expected))
[[ "$after" == "$expected_after" ]] || {
  echo "Unexpected priority-orders offset: before=$before after=$after expected_delta=$expected" >&2
  exit 1
}

records=$(mktemp)
trap 'rm -f -- "$records"' EXIT
if (( after > 0 )); then
  k exec kafka-client -- /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server "$BOOTSTRAP" --topic priority-orders --partition 0 \
    --offset earliest --max-messages "$after" --timeout-ms 10000 >"$records"
fi
count=$(jq -Rr --arg id "$event_id" 'fromjson? | select(.event_id == $id) | .event_id' "$records" | wc -l | tr -d ' ')
[[ "$count" == "$expected" ]] || {
  echo "Unexpected event count for $event_id: $count" >&2
  exit 1
}
if [[ "$expected" == 1 ]]; then
  payload=$(jq -Rc --arg id "$event_id" 'fromjson? | select(.event_id == $id)' "$records")
  [[ $(jq -r '.type' <<<"$payload") == priority-order-created ]] || {
    echo 'Recovered event payload does not match the expected type.' >&2
    exit 1
  }
  [[ $(jq -r '.padding | length' <<<"$payload") == 1024 ]] || {
    echo 'Recovered event payload does not contain the expected padding.' >&2
    exit 1
  }
fi
printf 'event_id=%s before_offset=%s after_offset=%s offset_delta=%s exact_event_count=%s payload_mismatches=0\n' \
  "$event_id" "$before" "$after" "$expected" "$count"
