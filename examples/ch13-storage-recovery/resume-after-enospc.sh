#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

lock=.state/resume-after-enospc.lock
mkdir "$lock" 2>/dev/null || {
  echo 'Another resume-after-enospc.sh process is already running.' >&2
  exit 1
}
trap 'rmdir -- "$lock"' EXIT

expected=.state/orders-through-enospc.jsonl
cat data/orders-before.jsonl data/orders-after-enospc.jsonl > "$expected"
bash verify-state.sh 6 3 3 data/orders-before.jsonl
k exec -i kafka-client -- /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" \
  --command-property acks=all < data/orders-after-enospc.jsonl
bash consume-and-commit.sh 5 8 after-enospc-consumer.jsonl \
  data/orders-resume-after-enospc.jsonl 3
bash verify-state.sh 8 8 3 "$expected"
