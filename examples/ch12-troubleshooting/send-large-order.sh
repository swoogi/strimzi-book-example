#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab
event_id=${1:?Usage: bash send-large-order.sh EVENT_ID RESULT_LABEL}
result_label=${2:?Usage: bash send-large-order.sh EVENT_ID RESULT_LABEL}
[[ "$event_id" =~ ^diagnostic-[a-z0-9-]+$ ]] || {
  echo 'Event ID must start with diagnostic- and contain lowercase letters, numbers, and hyphens.' >&2
  exit 1
}
[[ "$result_label" =~ ^[a-z0-9][a-z0-9-]*$ ]] || {
  echo 'Result label must contain lowercase letters, numbers, and hyphens.' >&2
  exit 1
}
result_dir=".state/large-$result_label"
if [[ -e "$result_dir" ]]; then
  echo "Large-message result already exists: $result_dir" >&2
  exit 1
fi
mkdir -p "$result_dir"

payload_file="$result_dir/payload.json"
padding=$(head -c 1024 /dev/zero | tr '\0' x)
printf '{"event_id":"%s","type":"priority-order-created","padding":"%s"}\n' \
  "$event_id" "$padding" >"$payload_file"
payload_bytes=$(wc -c <"$payload_file" | tr -d ' ')
before=$(k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server "$BOOTSTRAP" --topic priority-orders | \
  awk -F: '$1=="priority-orders" && $2==0 {print $3}')
printf 'event_id=%s payload_bytes=%s before_offset=%s\n' "$event_id" "$payload_bytes" "$before"
producer_exit=0
k exec -i kafka-client -- /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server "$BOOTSTRAP" --topic priority-orders --sync \
  --command-property acks=all --command-property retries=0 \
  --command-property compression.type=none \
  --command-property max.request.size=1048576 \
  --command-property request.timeout.ms=5000 \
  --command-property delivery.timeout.ms=7000 \
  --command-property max.block.ms=5000 <"$payload_file" \
  >"$result_dir/producer.stdout" 2>"$result_dir/producer.stderr" || producer_exit=$?
cat "$result_dir/producer.stdout"
cat "$result_dir/producer.stderr" >&2
after=$(k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server "$BOOTSTRAP" --topic priority-orders | \
  awk -F: '$1=="priority-orders" && $2==0 {print $3}')
printf 'producer_exit=%s after_offset=%s offset_delta=%s\n' \
  "$producer_exit" "$after" "$((after - before))"
printf 'event_id=%s\npayload_bytes=%s\nbefore_offset=%s\nproducer_exit=%s\nafter_offset=%s\noffset_delta=%s\n' \
  "$event_id" "$payload_bytes" "$before" "$producer_exit" "$after" "$((after - before))" \
  >"$result_dir/result.txt"
exit "$producer_exit"
