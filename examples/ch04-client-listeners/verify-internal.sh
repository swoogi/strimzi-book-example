#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

bootstrap=commerce-kafka-kafka-bootstrap:9092
input=data/internal-orders.txt

before=$(orders_end_offset "$bootstrap")
expected_count=$(awk 'NF { count++ } END { print count+0 }' "$input")
[[ "$expected_count" -gt 0 ]] || { echo "Input file has no records: $input" >&2; exit 1; }

echo "Sending $expected_count records through the internal listener from offset $before."
stderr_file=$(mktemp)
trap 'rm -f -- "$stderr_file"' EXIT
set +e
k exec -i kafka-client -- /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server "$bootstrap" --topic orders \
  --command-property acks=all --command-property delivery.timeout.ms=15000 \
  --command-property request.timeout.ms=5000 --command-property max.block.ms=15000 \
  < "$input" 2>"$stderr_file"
producer_status=$?
set -e
cat "$stderr_file" >&2
[[ "$producer_status" -eq 0 ]] || {
  echo "Internal producer failed with exit status $producer_status." >&2
  exit 1
}
after=$(orders_end_offset "$bootstrap")
[[ "$after" -eq $((before + expected_count)) ]] || {
  echo "Internal write did not add $expected_count records: before=$before after=$after producer_exit=$producer_status" >&2
  exit 1
}

actual_file=$(mktemp)
trap 'rm -f -- "$stderr_file" "$actual_file"' EXIT
k exec kafka-client -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server "$bootstrap" --topic orders --partition 0 --offset "$before" \
  --max-messages "$expected_count" --timeout-ms 15000 > "$actual_file"
diff -u "$input" "$actual_file"
cat "$actual_file"
echo "Internal path verified: producer_exit=$producer_status offset_range=[$before,$after) records=$expected_count"
