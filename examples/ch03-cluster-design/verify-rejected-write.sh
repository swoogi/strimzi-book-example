#!/usr/bin/env bash
set -Eeuo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
export KUBECONFIG="$PWD/.kubeconfig"
context=kind-strimzi-ch03-design
command -v kubectl >/dev/null || { echo 'Required command not found: kubectl' >&2; exit 1; }
[[ -f "$KUBECONFIG" ]] || { echo 'Lab kubeconfig not found. Complete prepare.sh first.' >&2; exit 1; }
k() { kubectl --context "$context" --request-timeout=90s -n kafka "$@"; }
bootstrap=commerce-kafka-kafka-bootstrap:9092
input=data/orders.txt

topic=$(k exec kafka-client -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$bootstrap" --describe --topic orders)
printf '%s\n' "$topic"
[[ "$topic" == *'ReplicationFactor: 3'* ]] || { echo 'Expected replication factor 3.' >&2; exit 1; }
[[ "$topic" == *'min.insync.replicas=2'* ]] || { echo 'Expected min.insync.replicas=2.' >&2; exit 1; }
isr=$(sed -n 's/.*Isr: \([^[:space:]]*\).*/\1/p' <<< "$topic")
IFS=',' read -r -a members <<< "$isr"
[[ "${#members[@]}" == 1 ]] || { echo "Expected actual ISR size 1; observed: $isr" >&2; exit 1; }
before=$(k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server "$bootstrap" --topic orders --time -1)

echo 'Attempting three records with acks=all; this write is expected to be rejected.'
set +e
output=$(k exec -i kafka-client -- /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server "$bootstrap" --topic orders \
  --command-property acks=all \
  --command-property delivery.timeout.ms=10000 \
  --command-property request.timeout.ms=5000 \
  --command-property max.block.ms=10000 < "$input" 2>&1)
producer_status=$?
set -e
printf '%s\n' "$output"
printf 'Producer exit status: %s\n' "$producer_status"
after=$(k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server "$bootstrap" --topic orders --time -1)
printf 'End offset before: %s | after: %s\n' "$before" "$after"
[[ "$before" == "$after" ]] || { echo 'Expected the end offset to remain unchanged.' >&2; exit 1; }
[[ "$output" == *'NOT_ENOUGH_REPLICAS'* || "$output" == *'NotEnoughReplicas'* ]] || {
  echo 'The write did not advance the offset, but no not-enough-replicas error was observed. The result is inconclusive.' >&2
  exit 1
}
echo 'Expected rejection verified: actual ISR 1 is below min.insync.replicas 2, and the end offset did not change.'
