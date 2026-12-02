#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

topic=${1:-}
input=${2:-}
if [[ -z "$topic" || -z "$input" || ! -f "$input" ]]; then
  echo 'Usage: bash verify-record.sh KAFKA_TOPIC INPUT_FILE' >&2
  exit 2
fi

actual=$(k exec kafka-client -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server "$BOOTSTRAP" --topic "$topic" --from-beginning \
  --max-messages 1 --timeout-ms 10000)
expected=$(<"$input")
[[ "$actual" == "$expected" ]] || {
  echo "Unexpected record from $topic: $actual" >&2
  exit 1
}
echo "Verified record from $topic:"
printf '%s\n' "$actual"
