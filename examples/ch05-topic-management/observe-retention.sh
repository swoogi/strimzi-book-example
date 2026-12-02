#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

offset() {
  local when=$1 output
  if ! output=$(k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server "$BOOTSTRAP" --topic orders --time "$when" \
  ); then
    echo 'Failed to query the orders offset.' >&2
    return 1
  fi
  [[ "$output" =~ ^orders:0:([0-9]+)$ ]] || {
    echo 'Unexpected offset output. Run this observation only on the initial one-partition orders topic.' >&2
    echo "Actual output: $output" >&2
    return 1
  }
  printf '%s\n' "${BASH_REMATCH[1]}"
}

produce() {
  local input=$1
  k exec -i kafka-client -- /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server "$BOOTSTRAP" --topic orders < "$input" >/dev/null
}

initial_earliest=$(offset earliest)
initial_latest=$(offset latest)
[[ "$initial_earliest" == 0 && "$initial_latest" == 0 ]] || {
  echo 'The orders topic already contains offsets. Recreate the lab before this one-time observation.' >&2
  exit 1
}

echo '[1] Producing three records that will become older than retention.ms.'
produce data/orders-expiring.txt
after_old=$(offset latest)
[[ "$after_old" == 3 ]] || {
  echo "Expected log end offset 3 after the first write, got $after_old." >&2
  exit 1
}
echo "Offsets after first write: earliest=$(offset earliest) latest=$after_old"

echo '[2] Waiting 10 seconds so the first segment becomes eligible for retention.'
sleep 10

echo '[3] Waiting for Kafka to remove the expired records from its readable range (timeout: 90s).'
deadline=$((SECONDS + 90))
while (( SECONDS < deadline )); do
  earliest=$(offset earliest)
  latest=$(offset latest)
  if (( earliest == 3 && latest == 3 )); then
    break
  fi
  sleep 1
done
[[ ${earliest:-0} -eq 3 && ${latest:-0} -eq 3 ]] || {
  echo "Expired records remained readable: earliest=${earliest:-unknown} latest=${latest:-unknown}." >&2
  exit 1
}

echo "Offsets after retention: earliest=$earliest latest=$latest"
echo 'The three expired records are no longer readable from Kafka.'
