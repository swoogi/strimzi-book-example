#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

event_id=order-1307
before=$(k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC")
[[ "$before" == 'orders:0:6' ]]

# tag::ch13-source-failed-producer[]
set +e
printf '{"event_id":"%s","status":"attempt-during-enospc"}\n' "$event_id" | \
  k exec -i kafka-client -- /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" \
    --command-property acks=all \
    --command-property delivery.timeout.ms=10000 \
    --command-property request.timeout.ms=5000 \
    >.state/order-1307.stdout 2>.state/order-1307.stderr
producer_exit=$?
set -e
printf 'event_id=%s producer_mode=async producer_exit=%s\n' \
  "$event_id" "$producer_exit" | tee .state/order-1307-status.txt
# end::ch13-source-failed-producer[]
cat .state/order-1307.stderr

after=$(k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC")
records=$(mktemp)
trap 'rm -f -- "$records"' EXIT
k exec kafka-client -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" --partition 0 \
  --offset "${before##*:}" --max-messages 1 --timeout-ms 15000 \
  2>/dev/null > "$records" || true

grep -Fq 'NotEnoughReplicasException' .state/order-1307.stderr || {
  echo 'The producer did not report the expected Kafka rejection.' >&2
  exit 1
}
[[ "$after" == "$before" ]] || {
  echo "The end offset changed after the failed write: before=$before after=$after" >&2
  exit 1
}
if grep -Fq "$event_id" "$records"; then
  echo "$event_id is present despite the failed acknowledgement; do not retry blindly." >&2
  exit 1
fi
printf 'before=%s after=%s event_present=false retry_decision=safe-for-this-observed-attempt\n' \
  "$before" "$after"
