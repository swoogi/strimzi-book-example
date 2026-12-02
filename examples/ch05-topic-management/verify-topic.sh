#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

expected=${1:-}
topic=${2:-}
case "$expected" in
  present|absent) ;;
  *) echo 'Usage: bash verify-topic.sh present|absent KAFKA_TOPIC' >&2; exit 2 ;;
esac
[[ -n "$topic" ]] || { echo 'Kafka topic name is required.' >&2; exit 2; }

topics=$(k exec kafka-client -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$BOOTSTRAP" --list)
if printf '%s\n' "$topics" | grep -Fxq "$topic"; then
  actual=present
else
  actual=absent
fi
echo "Kafka topic $topic: $actual"
[[ "$actual" == "$expected" ]] || {
  echo "Expected $expected but observed $actual." >&2
  exit 1
}
