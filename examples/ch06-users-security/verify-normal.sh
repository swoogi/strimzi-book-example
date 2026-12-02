#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

before=$(bash offset.sh)
[[ "$before" == 0 ]] || {
  echo "Expected an empty orders topic before the one-time normal write: $before" >&2
  exit 1
}
echo 'Sending two orders with the SCRAM order-writer.'
k exec -i kafka-client -- /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server "$SCRAM_BOOTSTRAP" --topic orders \
  --command-config /tmp/security/writer.properties --sync \
  < data/orders-scram.txt >/dev/null
after=$(bash offset.sh)
[[ "$after" == 2 ]] || {
  echo "Expected orders end offset 2 after SCRAM write: $after" >&2
  exit 1
}
echo 'Reading the same two orders with the mTLS delivery-reader and group delivery.'
actual=$(k exec kafka-client -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server "$MTLS_BOOTSTRAP" \
  --command-config /tmp/security/reader.properties \
  --topic orders --group delivery --from-beginning \
  --max-messages 2 --timeout-ms 15000)
expected=$(<data/orders-scram.txt)
[[ "$actual" == "$expected" ]] || {
  echo 'The mTLS consumer output did not match the two SCRAM records.' >&2
  printf '%s\n' "$actual" >&2
  exit 1
}
echo "Offsets: before=$before after=$after"
echo 'Verified records:'
printf '%s\n' "$actual"
