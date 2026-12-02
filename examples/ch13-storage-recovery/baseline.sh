#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

lock=.state/baseline.lock
mkdir "$lock" 2>/dev/null || {
  echo 'Another baseline.sh process is already running.' >&2
  exit 1
}
trap 'rmdir -- "$lock"' EXIT

before=$(k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC")
[[ "$before" == 'orders:0:0' ]] || {
  echo "Baseline requires an empty orders topic: $before" >&2
  exit 1
}

k exec -i kafka-client -- /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" \
  --command-property acks=all < data/orders-before.jsonl
bash consume-and-commit.sh 3 3 baseline-consumer.jsonl \
  data/orders-consumed-before-failure.jsonl 0
bash verify-state.sh 6 3 3 data/orders-before.jsonl
