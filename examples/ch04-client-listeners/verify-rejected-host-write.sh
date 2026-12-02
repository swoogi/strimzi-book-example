#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

input=data/rejected-orders.txt
bootstrap=commerce-kafka-kafka-bootstrap:9092

python3 check-host-ports.py closed 19993 19994
"$HOST_PYTHON" host-client.py probe
"$HOST_PYTHON" host-client.py metadata \
  --expect '0=127.0.0.1:19993,1=127.0.0.1:19994'
before=$(orders_end_offset "$bootstrap")
stdout_file=$(mktemp)
stderr_file=$(mktemp)
records_file=$(mktemp)
trap 'rm -f -- "$stdout_file" "$stderr_file" "$records_file"' EXIT
set +e
"$HOST_PYTHON" host-client.py produce "$input" >"$stdout_file" 2>"$stderr_file"
producer_status=$?
set -e
cat "$stdout_file"
cat "$stderr_file" >&2
[[ "$producer_status" -ne 0 ]] || {
  echo 'The host producer unexpectedly exited with status 0.' >&2
  exit 1
}
grep -E 'Connection refused|ECONNREFUSED|KafkaTimeoutError|NoBrokersAvailable|NodeNotReadyError' \
  "$stderr_file" >/dev/null || {
    echo 'The host producer failed without a recognized broker-connection error.' >&2
    exit 1
  }
after=$(orders_end_offset "$bootstrap")
[[ "$after" -eq "$before" ]] || {
  echo "Rejected input changed the end offset: before=$before after=$after" >&2
  exit 1
}
[[ "$before" -gt 0 ]] || { echo 'Expected existing records before rejection check.' >&2; exit 1; }
k exec kafka-client -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server "$bootstrap" --topic orders --partition 0 --offset earliest \
  --max-messages "$before" --timeout-ms 15000 > "$records_file"
record_count=$(awk 'NF { count++ } END { print count+0 }' "$records_file")
[[ "$record_count" -eq "$before" ]] || {
  echo "Could not inspect all existing records: expected=$before received=$record_count" >&2
  exit 1
}
while IFS= read -r record; do
  [[ -z "$record" ]] && continue
  if grep -Fqx "$record" "$records_file"; then
    echo "Rejected record appeared in the topic: $record" >&2
    exit 1
  fi
done < "$input"
echo "Expected host write failure verified: producer_exit=$producer_status end_offset=$before unchanged and rejected records absent."
