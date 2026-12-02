#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

stage=${1:-}
case "$stage" in
  empty|before|after|restored) ;;
  *) echo 'Usage: bash observe-compaction.sh {empty|before|after|restored}' >&2; exit 2 ;;
esac

offset() {
  local when=$1 output
  if ! output=$(k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server "$BOOTSTRAP" --topic order-latest --time "$when"); then
    echo 'Failed to query the order-latest offset.' >&2
    return 1
  fi
  [[ "$output" =~ ^order-latest:0:([0-9]+)$ ]] || {
    echo "Expected one order-latest partition; received: $output" >&2
    return 1
  }
  printf '%s\n' "${BASH_REMATCH[1]}"
}

if [[ "$stage" == empty ]]; then
  earliest=$(offset earliest)
  latest=$(offset latest)
  [[ "$earliest" == 0 && "$latest" == 0 ]] || {
    echo "The topic is not empty (earliest=$earliest latest=$latest). Recreate the lab before producing the fixed input." >&2
    exit 1
  }
  echo 'order-latest has one empty partition: earliest=0 latest=0.'
  exit 0
fi

if [[ "$stage" == restored ]]; then
  config=$(k exec kafka-client -- /opt/kafka/bin/kafka-configs.sh \
    --bootstrap-server "$BOOTSTRAP" --entity-type topics \
    --entity-name order-latest --describe)
  [[ "$config" == *'cleanup.policy=compact'* \
    && "$config" == *'min.cleanable.dirty.ratio=0.5'* \
    && "$config" != *'segment.ms='* ]] || {
    echo 'The normal compact policy was not restored:' >&2
    echo "$config" >&2
    exit 1
  }
  echo 'Normal policy confirmed: compact, dirty ratio 0.5, no segment.ms override.'
  exit 0
fi

expected_latest=3
if [[ "$stage" == after ]]; then expected_latest=4; fi
latest=$(offset latest)
[[ "$latest" == "$expected_latest" ]] || {
  echo "Expected log end offset $expected_latest for $stage, got $latest. Do not resend the fixed input." >&2
  exit 1
}

expected_before=$'Offset:0|order-001|CREATED\nOffset:1|order-002|CREATED\nOffset:2|order-001|PAID'
expected_after=$'Offset:1|order-002|CREATED\nOffset:2|order-001|PAID\nOffset:3|order-003|CREATED'
expected=$expected_before
if [[ "$stage" == after ]]; then expected=$expected_after; fi

tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT

read_three() {
  local other_diagnostics
  if ! k exec kafka-client -- /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server "$BOOTSTRAP" --topic order-latest \
    --from-beginning --max-messages 3 --timeout-ms 5000 \
    --formatter-property print.offset=true \
    --formatter-property print.key=true \
    --formatter-property 'key.separator=|' >"$tmp/records" 2>"$tmp/diagnostics"; then
    echo 'Kafka consumer failed:' >&2
    cat "$tmp/diagnostics" >&2
    return 1
  fi
  if grep -Eiq 'error|exception|timed out' "$tmp/diagnostics"; then
    echo 'Kafka consumer reported an error:' >&2
    cat "$tmp/diagnostics" >&2
    return 1
  fi
  if [[ $(grep -Fxc 'Processed a total of 3 messages' "$tmp/diagnostics" || true) != 1 ]]; then
    echo 'Kafka consumer did not confirm three processed messages:' >&2
    cat "$tmp/diagnostics" >&2
    return 1
  fi
  other_diagnostics=$(sed '/^Processed a total of 3 messages$/d' "$tmp/diagnostics")
  if [[ -n "$other_diagnostics" ]]; then
    printf '%s\n' "$other_diagnostics" >&2
  fi
}

if [[ "$stage" == before ]]; then
  read_three
  [[ $(cat "$tmp/records") == "$expected" ]] || {
    echo 'The initial keyed records or offsets differ from the fixed input:' >&2
    cat "$tmp/records" >&2
    exit 1
  }
else
  echo 'Waiting for the inactive segment to be compacted (timeout: 120s).'
  deadline=$((SECONDS + 120))
  while (( SECONDS < deadline )); do
    read_three
    if [[ $(cat "$tmp/records") == "$expected" ]]; then
      break
    fi
    sleep 2
  done
  [[ $(cat "$tmp/records") == "$expected" ]] || {
    echo 'The exact latest records were not observed before the deadline.' >&2
    cat "$tmp/records" >&2
    exit 1
  }
fi

echo "order-latest $stage: log end offset $latest; exactly three records processed:"
cat "$tmp/records"
