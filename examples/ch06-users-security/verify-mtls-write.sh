#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

before=$(bash offset.sh)
echo 'Sending one order with the mTLS delivery-reader after its temporary ACL change.'
k exec -i kafka-client -- /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server "$MTLS_BOOTSTRAP" --topic orders \
  --command-config /tmp/security/reader-producer.properties --sync \
  < data/order-mtls.txt >/dev/null
after=$(bash offset.sh)
[[ "$after" -eq $((before + 1)) ]] || {
  echo "Expected the mTLS write to increase the end offset by 1: before=$before after=$after" >&2
  exit 1
}
actual=$(k exec kafka-client -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server "$MTLS_BOOTSTRAP" \
  --command-config /tmp/security/reader.properties \
  --topic orders --partition 0 --offset "$before" \
  --max-messages 1 --timeout-ms 10000)
expected=$(<data/order-mtls.txt)
[[ "$actual" == "$expected" ]] || {
  echo "Unexpected record after mTLS write: $actual" >&2
  exit 1
}
echo "mTLS write verified: before=$before after=$after"
printf '%s\n' "$actual"
