#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

lock=.state/finalize-replacement.lock
mkdir "$lock" 2>/dev/null || {
  echo 'Another finalize-replacement.sh process is already running.' >&2
  exit 1
}
trap 'rmdir -- "$lock"' EXIT

expected=.state/orders-final.jsonl
k exec -i kafka-client -- /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" \
  --command-property acks=all < data/orders-after-replacement.jsonl
bash consume-and-commit.sh 1 9 after-replacement-consumer.jsonl \
  data/orders-after-replacement.jsonl 8
cat data/orders-before.jsonl data/orders-after-enospc.jsonl \
  data/orders-after-replacement.jsonl > "$expected"
bash verify-state.sh 9 9 3 "$expected"
