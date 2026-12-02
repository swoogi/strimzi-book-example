#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

input=${1:-data/external-orders.txt}
bootstrap=commerce-kafka-kafka-bootstrap:9092

count=$(awk 'NF { count++ } END { print count+0 }' "$input")
[[ "$count" -gt 0 ]] || { echo "Input file has no records: $input" >&2; exit 1; }
before=$(orders_end_offset "$bootstrap")
"$HOST_PYTHON" host-client.py produce "$input"
after=$(orders_end_offset "$bootstrap")
[[ "$after" -eq $((before + count)) ]] || {
  echo "Host write did not add $count records: before=$before after=$after" >&2
  exit 1
}
actual_file=$(mktemp)
trap 'rm -f -- "$actual_file"' EXIT
k exec kafka-client -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server "$bootstrap" --topic orders --partition 0 --offset "$before" \
  --max-messages "$count" --timeout-ms 15000 > "$actual_file"
diff -u "$input" "$actual_file"
cat "$actual_file"
echo "Host-to-internal path verified: offset_range=[$before,$after) records=$count"
