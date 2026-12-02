#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

expected_end=${1:?Usage: bash verify-state.sh END COMMITTED ISR EXPECTED_FILE}
expected_committed=${2:?Usage: bash verify-state.sh END COMMITTED ISR EXPECTED_FILE}
expected_isr=${3:?Usage: bash verify-state.sh END COMMITTED ISR EXPECTED_FILE}
expected_file=${4:?Usage: bash verify-state.sh END COMMITTED ISR EXPECTED_FILE}
[[ -f "$expected_file" ]]

offset_line=$(k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC")
[[ "$offset_line" == "orders:0:$expected_end" ]] || {
  echo "Unexpected end offset: $offset_line" >&2
  exit 1
}

group_line=$(k exec kafka-client -- /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server "$BOOTSTRAP" --describe --group "$GROUP" | \
  awk '$1=="fulfillment" && $2=="orders" && $3=="0" {print $4, $5, $6}')
read -r committed group_end lag <<<"$group_line"
[[ "$committed" == "$expected_committed" && "$group_end" == "$expected_end" ]]
[[ "$lag" -eq $((expected_end - expected_committed)) ]]

topic_output=$(k exec kafka-client -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$BOOTSTRAP" --describe --topic "$TOPIC")
partition_line=$(printf '%s\n' "$topic_output" | grep 'Partition: 0')
isr=$(sed -E 's/.*Isr: ([0-9,]+).*/\1/' <<<"$partition_line")
isr_count=$(tr ',' '\n' <<<"$isr" | grep -c .)
[[ "$isr_count" -eq "$expected_isr" ]] || {
  echo "Unexpected ISR count: $partition_line" >&2
  exit 1
}

actual=$(mktemp)
trap 'rm -f -- "$actual"' EXIT
k exec kafka-client -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" --partition 0 \
  --offset earliest --max-messages "$expected_end" --timeout-ms 30000 \
  2>/dev/null > "$actual"
diff -u "$expected_file" "$actual"

printf 'orders_end=%s fulfillment_committed=%s lag=%s isr=%s\n' \
  "$expected_end" "$expected_committed" "$lag" "$isr"
cat "$actual"
