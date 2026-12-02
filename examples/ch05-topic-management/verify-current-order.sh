#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

offset_total() {
  local when=$1 output topic partition value count=0 total=0
  local seen_zero= seen_one=
  if ! output=$(k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server "$BOOTSTRAP" --topic orders --time "$when"); then
    echo 'Failed to query the orders offsets.' >&2
    return 1
  fi
  while IFS=: read -r topic partition value; do
    [[ "$topic" == orders && "$partition" =~ ^[01]$ && "$value" =~ ^[0-9]+$ ]] || {
      echo "Unexpected offset row: $topic:$partition:$value" >&2
      return 1
    }
    if [[ "$partition" == 0 ]]; then
      [[ -z "$seen_zero" ]] || { echo 'Duplicate offset row for partition 0.' >&2; return 1; }
      seen_zero=1
    else
      [[ -z "$seen_one" ]] || { echo 'Duplicate offset row for partition 1.' >&2; return 1; }
      seen_one=1
    fi
    count=$((count + 1))
    total=$((total + value))
  done <<< "$output"
  [[ "$count" == 2 && -n "$seen_zero" && -n "$seen_one" ]] || {
    echo "Expected one offset row for each of two orders partitions: $output" >&2
    return 1
  }
  printf '%s\n' "$total"
}

before_earliest=$(offset_total earliest)
before_latest=$(offset_total latest)
[[ "$before_earliest" == "$before_latest" ]] || {
  echo 'The orders topic already has readable records. Recreate the lab before this one-time write.' >&2
  exit 1
}
echo 'Producing one current order record after the long retention policy is Ready.'
k exec -i kafka-client -- /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server "$BOOTSTRAP" --topic orders \
  < data/orders-current.txt >/dev/null
after_latest=$(offset_total latest)
[[ "$after_latest" -eq $((before_latest + 1)) ]] || {
  echo "Expected the log end offset total to increase by 1: before=$before_latest after=$after_latest" >&2
  exit 1
}
actual=$(k exec kafka-client -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server "$BOOTSTRAP" --topic orders --from-beginning \
  --max-messages 1 --timeout-ms 10000)
expected=$(<data/orders-current.txt)
[[ "$actual" == "$expected" ]] || {
  echo "Unexpected current record: $actual" >&2
  exit 1
}
echo 'Current record read after policy recovery:'
printf '%s\n' "$actual"
