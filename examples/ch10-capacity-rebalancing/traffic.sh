#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

offset_total() {
  k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server commerce-kafka-kafka-bootstrap:9092 \
    --topic orders --time -1 | awk -F: '{ total += $3 } END { print total + 0 }'
}

case "${1:-}" in
  load)
    before=$(offset_total)
    [[ "$before" == 0 ]] || {
      echo "Load refused: orders already has $before records; expected 0." >&2
      exit 1
    }
    echo 'Appending 20000 synthetic 1024-byte records to orders at a target 500 records/s.'
    echo 'Interrupting may leave a partial batch. A fresh cluster is required before retrying.'
    k exec kafka-client -- /opt/kafka/bin/kafka-producer-perf-test.sh \
      --topic orders --num-records 20000 --record-size 1024 --throughput 500 \
      --command-property bootstrap.servers=commerce-kafka-kafka-bootstrap:9092 \
      acks=all enable.idempotence=true
    after=$(offset_total)
    [[ "$after" == 20000 ]] || {
      echo "Load count mismatch: expected 20000 records, observed $after." >&2
      exit 1
    }
    printf 'Load verified: before=%s after=%s appended=%s\n' \
      "$before" "$after" "$((after - before))"
    ;;
  pulse)
    echo 'The live 30-record pulse is part of observe-movement.py; do not send it separately.' >&2
    exit 1
    ;;
  consume)
    batch=${2:-}
    [[ "$batch" =~ ^[a-z][a-z0-9-]{0,31}$ ]] || {
      echo 'Batch ID must start with a lowercase letter and contain only lowercase letters, digits, or hyphens.' >&2
      exit 1
    }
    total=$(offset_total)
    [[ "$total" == 20030 ]] || {
      echo "Consume refused: expected 20030 records, observed $total." >&2
      exit 1
    }
    group="rebalance-check-$batch"
    output_file="/tmp/ch10-$batch-consumed.txt"
    echo "Reading exactly $total records with group $group."
    k exec kafka-client -- rm -f "$output_file"
    k exec kafka-client -- sh -c \
      "/opt/kafka/bin/kafka-console-consumer.sh \
      --bootstrap-server commerce-kafka-kafka-bootstrap:9092 \
      --topic orders --group '$group' --from-beginning \
      --max-messages '$total' --timeout-ms 30000 \
      --command-property auto.commit.interval.ms=100 > '$output_file'"
    actual_lines=$(k exec kafka-client -- wc -l "$output_file" | awk '{print $1}')
    [[ "$actual_lines" == "$total" ]] || {
      echo "Consumer line count mismatch: expected $total, observed $actual_lines." >&2
      exit 1
    }
    k exec kafka-client -- awk -v expected=30 '
      /^30\./ {
        if ($0 !~ /^30\.[0-9]+$/) {
          invalid++
          next
        }
        split($0, parts, /\./)
        sequence = parts[2] + 0
        if (sequence < 0 || sequence >= expected || sprintf("%d", sequence) != parts[2]) {
          invalid++
        } else {
          seen[sequence]++
        }
      }
      END {
        unique = 0
        duplicate = 0
        for (sequence = 0; sequence < expected; sequence++) {
          if (seen[sequence] == 1) unique++
          if (seen[sequence] > 1) duplicate += seen[sequence] - 1
        }
        printf "Exact events: values=30.0..30.29 expected=%d unique=%d duplicate=%d invalid=%d\n",
          expected, unique, duplicate, invalid + 0
        exit !(unique == expected && duplicate == 0 && invalid == 0)
      }
    ' "$output_file"

    deadline=$((SECONDS + 30))
    while (( SECONDS < deadline )); do
      description=$(k exec kafka-client -- /opt/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server commerce-kafka-kafka-bootstrap:9092 \
        --group "$group" --describe)
      lag_state=$(printf '%s\n' "$description" | awk -v group="$group" '
        $1 == group && $2 == "orders" && $3 ~ /^[0-9]+$/ && $6 ~ /^[0-9]+$/ {
          partitions++
          lag += $6
        }
        END { printf "%d %d", partitions + 0, lag + 0 }
      ')
      [[ "$lag_state" == '6 0' ]] && break
      sleep 1
    done
    [[ "$lag_state" == '6 0' ]] || {
      printf '%s\n' "$description" >&2
      echo "Consumer lag did not reach zero: partitions/lag=$lag_state." >&2
      exit 1
    }
    printf '%s\n' "$description"
    echo 'Consumption verified: partitions=6 total_lag=0.'
    ;;
  roundtrip)
    event=${2:-}
    [[ "$event" =~ ^[a-z][a-z0-9-]{0,31}$ ]] || {
      echo 'Event ID must start with a lowercase letter and contain only lowercase letters, digits, or hyphens.' >&2
      exit 1
    }
    before=$(offset_total)
    [[ "$before" == 20030 ]] || {
      echo "Roundtrip refused: expected 20030 existing records, observed $before." >&2
      exit 1
    }
    payload="ch10-post-scale|$event|status=verified"
    printf '%s\n' "$payload" | k exec -i kafka-client -- \
      /opt/kafka/bin/kafka-console-producer.sh \
      --bootstrap-server commerce-kafka-kafka-bootstrap:9092 \
      --topic orders \
      --command-property acks=all \
      --command-property enable.idempotence=true
    after=$(offset_total)
    [[ "$after" == 20031 ]] || {
      echo "Roundtrip append mismatch: expected total 20031, observed $after." >&2
      exit 1
    }

    group="post-scale-check-$event"
    output_file="/tmp/ch10-$event-post-scale.txt"
    k exec kafka-client -- rm -f "$output_file"
    k exec kafka-client -- sh -c \
      "/opt/kafka/bin/kafka-console-consumer.sh \
      --bootstrap-server commerce-kafka-kafka-bootstrap:9092 \
      --topic orders --group '$group' --from-beginning \
      --max-messages '$after' --timeout-ms 30000 \
      --command-property auto.commit.interval.ms=100 > '$output_file'"
    matches=$(k exec kafka-client -- awk -v payload="$payload" \
      '$0 == payload { count++ } END { print count + 0 }' "$output_file")
    [[ "$matches" == 1 ]] || {
      echo "Post-scale payload mismatch: expected one exact match, observed $matches." >&2
      exit 1
    }

    deadline=$((SECONDS + 30))
    while (( SECONDS < deadline )); do
      description=$(k exec kafka-client -- /opt/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server commerce-kafka-kafka-bootstrap:9092 \
        --group "$group" --describe)
      lag_state=$(printf '%s\n' "$description" | awk -v group="$group" '
        $1 == group && $2 == "orders" && $3 ~ /^[0-9]+$/ && $6 ~ /^[0-9]+$/ {
          partitions++
          lag += $6
        }
        END { printf "%d %d", partitions + 0, lag + 0 }
      ')
      [[ "$lag_state" == '6 0' ]] && break
      sleep 1
    done
    [[ "$lag_state" == '6 0' ]] || {
      printf '%s\n' "$description" >&2
      echo "Post-scale consumer lag did not reach zero: partitions/lag=$lag_state." >&2
      exit 1
    }
    printf '%s\n' "$description"
    printf 'Post-scale roundtrip verified: event=%s exact_matches=1 before=%s after=%s partitions=6 total_lag=0\n' \
      "$event" "$before" "$after"
    ;;
  *) echo 'Usage: bash traffic.sh load|consume BATCH_ID|roundtrip EVENT_ID' >&2; exit 1 ;;
esac
