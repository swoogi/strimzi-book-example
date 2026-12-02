#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
[[ -f .kubeconfig ]] || { echo 'Lab kubeconfig not found.' >&2; exit 1; }
export KUBECONFIG="$PWD/.kubeconfig"
context=kind-strimzi-ch01-first
received=$(mktemp)
trap 'rm -f "$received"' EXIT
trap 'echo "Round trip failed. No automatic retry was attempted." >&2' ERR

# tag::ch01-first-source-09[]
START_OFFSET=$(bash get-offset.sh)
printf 'Start offset: %s\n' "$START_OFFSET"

kubectl --context "$context" -n kafka exec -i kafka-client -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server first-kafka-kafka-bootstrap:9092 \
  --topic orders < data/orders.txt

END_OFFSET=$(bash get-offset.sh)
if (( END_OFFSET != START_OFFSET + 3 )); then
  printf 'Expected end offset %s, got %s.\n' \
    "$((START_OFFSET + 3))" "$END_OFFSET" >&2
  exit 1
fi
printf 'End offset: %s (increased by 3)\n' "$END_OFFSET"

kubectl --context "$context" -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server first-kafka-kafka-bootstrap:9092 \
  --topic orders --partition 0 --offset "$START_OFFSET" \
  --max-messages 3 --timeout-ms 30000 >"$received"
cmp -s data/orders.txt "$received" || {
  echo 'Received content differs from data/orders.txt.' >&2
  diff -u data/orders.txt "$received" >&2 || true
  exit 1
}
# end::ch01-first-source-09[]

cat "$received"
echo 'Received messages match data/orders.txt exactly.'
