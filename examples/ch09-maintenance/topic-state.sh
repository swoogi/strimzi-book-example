#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

expected_isr=${1:?Usage: bash topic-state.sh EXPECTED_ISR_COUNT}
[[ "$expected_isr" =~ ^[1-3]$ ]]
output=$(k exec kafka-client -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$SCRAM_BOOTSTRAP" \
  --command-config /tmp/security/observer.properties \
  --describe --topic orders)
printf '%s\n' "$output"
partition_count=$(printf '%s\n' "$output" | grep -c $'\tTopic: orders\tPartition:')
[[ "$partition_count" -eq 3 ]]
bad=$(printf '%s\n' "$output" | awk -F'Isr: ' -v expected="$expected_isr" '
  /Partition:/ { split($2, tail, /[[:space:]]/); count=split(tail[1], members, ","); if (count != expected) bad++ }
  END { print bad+0 }
')
[[ "$bad" -eq 0 ]] || {
  echo "Not every orders partition has ISR count $expected_isr." >&2
  exit 1
}
printf '%s\n' "$output" | grep -E '(^|[[:space:],])min\.insync\.replicas=2([[:space:],]|$)' >/dev/null || {
  echo 'orders min.insync.replicas is not 2.' >&2
  exit 1
}
