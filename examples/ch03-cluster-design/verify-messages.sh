#!/usr/bin/env bash
set -Eeuo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
export KUBECONFIG="$PWD/.kubeconfig"
context=kind-strimzi-ch03-design
command -v kubectl >/dev/null || { echo 'Required command not found: kubectl' >&2; exit 1; }
[[ -f "$KUBECONFIG" ]] || { echo 'Lab kubeconfig not found. Complete prepare.sh first.' >&2; exit 1; }
k() { kubectl --context "$context" --request-timeout=90s -n kafka "$@"; }
trap 'echo "Verification failed. Messages may have been written. Inspect orders before retrying; no data was deleted." >&2' ERR
bootstrap=commerce-kafka-kafka-bootstrap:9092
input=data/orders.txt
count=$(awk 'END {print NR}' "$input")
[[ "$count" == 3 ]] || { echo 'Expected exactly three input records.' >&2; exit 1; }

echo '[1] Reading the current end offset. Each successful run adds three records.'
offsets=$(k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server "$bootstrap" --topic orders --time -1)
[[ "$offsets" =~ ^orders:0:([0-9]+)$ ]] || {
  printf 'Expected a single-partition orders topic; observed offsets:\n%s\n' "$offsets" >&2
  exit 1
}
start_offset=${BASH_REMATCH[1]}
printf 'Partition: 0 | start offset: %s\n' "$start_offset"

echo '[2] Sending three records with acks=all.'
k exec -i kafka-client -- /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server "$bootstrap" --topic orders \
  --command-property acks=all \
  --command-property delivery.timeout.ms=60000 \
  --command-property max.block.ms=60000 < "$input"

printf '[3] Reading partition 0 from offset %s and comparing this run.\n' "$start_offset"
received=$(k exec kafka-client -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server "$bootstrap" --topic orders --partition 0 \
  --offset "$start_offset" --max-messages 3 --timeout-ms 30000)
printf '%s\n' "$received"
[[ "$received" == "$(< "$input")" ]] || { echo 'Message comparison failed.' >&2; exit 1; }
expected_end=$((10#$start_offset + 3))
end_offsets=$(k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server "$bootstrap" --topic orders --time -1)
[[ "$end_offsets" == "orders:0:$expected_end" ]] || {
  printf 'Unexpected final offsets: %s\n' "$end_offsets" >&2
  exit 1
}
printf 'Verified offset range: [%s, %s)\n' "$start_offset" "$expected_end"
echo 'Verification complete: sent 3 records, read 3 records, contents match.'
