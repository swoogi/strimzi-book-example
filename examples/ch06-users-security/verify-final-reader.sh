#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

actual=$(k exec kafka-client -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server "$MTLS_BOOTSTRAP" \
  --command-config /tmp/security/reader.properties \
  --topic orders --group delivery --max-messages 1 --timeout-ms 10000)
expected=$(<data/order-mtls.txt)
[[ "$actual" == "$expected" ]] || {
  echo "Unexpected final delivery record: $actual" >&2
  exit 1
}
echo 'Minimal reader ACL restored; mTLS group read succeeded:'
printf '%s\n' "$actual"
