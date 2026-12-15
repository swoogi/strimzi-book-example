#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

[[ $# -eq 4 ]] || {
  echo 'Usage: bash verify-lag-state.sh CURRENT END LAG {firing|inactive}' >&2
  exit 2
}
expected_current=$1
expected_end=$2
expected_lag=$3
expected_alert=$4
for value in "$expected_current" "$expected_end" "$expected_lag"; do
  [[ "$value" =~ ^[0-9]+$ ]] || {
    echo "Offsets and lag must be non-negative integers: $value" >&2
    exit 2
  }
done
[[ "$expected_alert" =~ ^(firing|inactive)$ ]] || {
  echo "Invalid alert state: $expected_alert" >&2
  exit 2
}

expected_row="delivery|orders|0|$expected_current|$expected_end|$expected_lag"
deadline=$((SECONDS + 150))
last_group_query=not-run
while :; do
  description=
  row=
  if description=$(k exec kafka-client -- /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server "$BOOTSTRAP" --describe --group delivery); then
    last_group_query=success
    row=$(awk '$1=="delivery" && $2=="orders" && $3==0 {print $1"|"$2"|"$3"|"$4"|"$5"|"$6}' \
      <<<"$description")
  else
    last_group_query=failed
  fi
  metric=$(bash query-value.sh \
    'sum(kafka_consumergroup_lag{consumergroup="delivery",topic="orders"})' \
    2>/dev/null || true)
  if [[ "$row" == "$expected_row" && "$metric" == "$expected_lag" ]]; then
    break
  fi
  if (( SECONDS >= deadline )); then
    echo "Timed out waiting for lag state: cli=$row metric=$metric expected=$expected_row last group query=$last_group_query" >&2
    exit 1
  fi
  sleep 5
done

bash verify-collection.sh "$expected_lag"
bash wait-alert.sh DeliveryLag "$expected_alert"
under_replicated=$(bash query-value.sh \
  'sum(kafka_server_replicamanager_underreplicatedpartitions)')
[[ "$under_replicated" == 0 ]] || {
  echo "Under-replicated partitions changed during the lag scenario: $under_replicated" >&2
  exit 1
}

echo "Lag state: current=$expected_current end=$expected_end lag=$metric alert=$expected_alert"
echo "Under-replicated partitions: $under_replicated"
