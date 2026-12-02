#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

CLI=/opt/kafka/bin

group_row() {
  local description
  if ! description=$(k exec kafka-client -- "$CLI/kafka-consumer-groups.sh" \
    --bootstrap-server "$BOOTSTRAP" --describe --group delivery); then
    return 1
  fi
  awk '$1=="delivery" && $2=="orders" && $3==0 {print $4"|"$5"|"$6}' \
    <<<"$description"
}

wait_group_row() {
  local expected=$1 row deadline last_group_query=not-run
  deadline=$((SECONDS + 90))
  while :; do
    row=
    if row=$(group_row); then
      last_group_query=success
    else
      last_group_query=failed
    fi
    if [[ "$row" == "$expected" ]]; then
      printf 'delivery|orders|0|%s\n' "$row"
      return 0
    fi
    if (( SECONDS >= deadline )); then
      echo "Timed out waiting for delivery row $expected; actual=$row last group query=$last_group_query" >&2
      return 1
    fi
    sleep 3
  done
}

case "${1:-}" in
  seed)
    offsets=$(k exec kafka-client -- "$CLI/kafka-get-offsets.sh" \
      --bootstrap-server "$BOOTSTRAP" --topic orders)
    groups=$(k exec kafka-client -- "$CLI/kafka-consumer-groups.sh" \
      --bootstrap-server "$BOOTSTRAP" --list)
    [[ "$offsets" == 'orders:0:0' && ! "$groups" =~ (^|$'\n')delivery($|$'\n') ]] || {
      echo "Seed requires an empty orders topic and no delivery group: offsets=$offsets" >&2
      exit 1
    }
    [[ $(wc -l < data/orders.txt | tr -d ' ') -eq 3 ]] || {
      echo 'Seed input must contain exactly three records.' >&2
      exit 1
    }
    echo 'Sending three seed records and consuming them exactly with group delivery.'
    k exec -i kafka-client -- "$CLI/kafka-console-producer.sh" \
      --bootstrap-server "$BOOTSTRAP" --topic orders \
      --command-property acks=all < data/orders.txt
    seed_output=$(mktemp)
    remove_seed_output() {
      rm -f -- "$seed_output"
    }
    trap remove_seed_output EXIT
    k exec kafka-client -- "$CLI/kafka-console-consumer.sh" \
      --bootstrap-server "$BOOTSTRAP" --topic orders --group delivery \
      --from-beginning --max-messages 3 --timeout-ms 30000 \
      --command-property enable.auto.commit=true \
      --command-property auto.commit.interval.ms=1000 > "$seed_output"
    [[ $(wc -l < "$seed_output" | tr -d ' ') -eq 3 ]] || {
      echo 'The delivery consumer did not return exactly three seed records.' >&2
      exit 1
    }
    cmp -- data/orders.txt "$seed_output" || {
      echo 'Consumed seed records differ from data/orders.txt.' >&2
      exit 1
    }
    wait_group_row '3|3|0'
    cat "$seed_output"
    echo "Seed bytes: $(wc -c < "$seed_output"); SHA-256: $(shasum -a 256 "$seed_output" | cut -d' ' -f1)"
    echo 'Exact seed comparison passed: 3 records.'
    ;;
  burst)
    [[ $(group_row || true) == '3|3|0' ]] || {
      echo 'Burst requires the verified 3|3|0 delivery baseline.' >&2
      exit 1
    }
    mkdir -p results
    [[ ! -e results/lag-records.ndjson && ! -L results/lag-records.ndjson ]] || {
      echo 'The lag input file already exists; refusing duplicate input.' >&2
      exit 1
    }
    awk 'BEGIN {
      payload=""; for (i=1; i<=210; i++) payload=payload "x"
      for (i=1; i<=1200; i++)
        printf "{\"eventId\":\"lag-%06d\",\"payload\":\"%s\"}\n", i, payload
    }' > results/lag-records.ndjson
    [[ $(wc -l < results/lag-records.ndjson | tr -d ' ') -eq 1200 ]] || {
      echo 'Could not create exactly 1200 lag records.' >&2
      exit 1
    }
    echo 'Sending 1200 deterministic records while group delivery is stopped.'
    k exec -i kafka-client -- "$CLI/kafka-console-producer.sh" \
      --bootstrap-server "$BOOTSTRAP" --topic orders \
      --command-property acks=all < results/lag-records.ndjson
    wait_group_row '3|1203|1200'
    ;;
  consume)
    [[ $(group_row || true) == '3|1203|1200' ]] || {
      echo 'Catch-up requires the verified 3|1203|1200 lag state.' >&2
      exit 1
    }
    [[ -f results/lag-records.ndjson && ! -L results/lag-records.ndjson ]] || {
      echo 'The exact lag input file is missing or unsafe.' >&2
      exit 1
    }
    output=$(mktemp)
    remove_output() {
      rm -f -- "$output"
    }
    trap remove_output EXIT
    echo 'Consuming and comparing exactly 1200 records with group delivery.'
    k exec kafka-client -- "$CLI/kafka-console-consumer.sh" \
      --bootstrap-server "$BOOTSTRAP" --topic orders --group delivery \
      --max-messages 1200 --timeout-ms 60000 \
      --command-property enable.auto.commit=true \
      --command-property auto.commit.interval.ms=1000 > "$output"
    [[ $(wc -l < "$output" | tr -d ' ') -eq 1200 ]] || {
      echo 'The delivery consumer did not return exactly 1200 records.' >&2
      exit 1
    }
    cmp -- results/lag-records.ndjson "$output" || {
      echo 'Consumed lag records differ from the deterministic input.' >&2
      exit 1
    }
    wait_group_row '1203|1203|0'
    echo "Lag bytes: $(wc -c < "$output"); SHA-256: $(shasum -a 256 "$output" | cut -d' ' -f1)"
    head -1 "$output"
    tail -1 "$output"
    echo 'Exact record comparison passed: 1200 records.'
    ;;
  status)
    k exec kafka-client -- "$CLI/kafka-consumer-groups.sh" \
      --bootstrap-server "$BOOTSTRAP" --describe --group delivery
    ;;
  replicas)
    k exec kafka-client -- "$CLI/kafka-topics.sh" \
      --bootstrap-server "$BOOTSTRAP" --describe --topic orders
    ;;
  roundtrip)
    id=${2:-}
    [[ "$id" =~ ^[a-z0-9][a-z0-9-]{0,31}$ ]] || {
      echo 'Round-trip ID must match [a-z0-9][a-z0-9-]{0,31}.' >&2
      exit 2
    }
    before=$(k exec kafka-client -- "$CLI/kafka-get-offsets.sh" \
      --bootstrap-server "$BOOTSTRAP" --topic healthcheck |
      awk -F: '$1=="healthcheck" && $2==0 {print $3}')
    [[ "$before" =~ ^[0-9]+$ ]] || {
      echo "Could not read the healthcheck end offset: $before" >&2
      exit 1
    }
    record="{\"checkId\":\"$id\",\"status\":\"OK\"}"
    printf '%s\n' "$record" | k exec -i kafka-client -- \
      "$CLI/kafka-console-producer.sh" --bootstrap-server "$BOOTSTRAP" \
      --topic healthcheck --command-property acks=all
    after=$(k exec kafka-client -- "$CLI/kafka-get-offsets.sh" \
      --bootstrap-server "$BOOTSTRAP" --topic healthcheck |
      awk -F: '$1=="healthcheck" && $2==0 {print $3}')
    [[ "$after" -eq $((before + 1)) ]] || {
      echo "Healthcheck offset did not advance by one: before=$before after=$after" >&2
      exit 1
    }
    actual=$(k exec kafka-client -- "$CLI/kafka-console-consumer.sh" \
      --bootstrap-server "$BOOTSTRAP" --topic healthcheck --partition 0 \
      --offset "$before" --max-messages 1 --timeout-ms 30000)
    [[ "$actual" == "$record" ]] || {
      echo "Unexpected round-trip record: $actual" >&2
      exit 1
    }
    echo "Round-trip data: $actual; end offset=$before -> $after"
    echo "Kafka round trip verified: id=$id offset=$before"
    ;;
  *)
    echo 'Usage: bash traffic.sh {seed|burst|consume|status|replicas|roundtrip ID}' >&2
    exit 2
    ;;
esac
