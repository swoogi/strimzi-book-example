#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

operator=$(k exec kafka-client -- curl --fail --silent --show-error \
  --connect-timeout 5 --max-time 20 http://operator-metrics:8080/metrics)
grep -q '^strimzi_reconciliations_total' <<<"$operator"

echo 'Waiting for a successful Extra Metrics collection on port 9404 (timeout: 120s).'
deadline=$((SECONDS + 120))
while :; do
  if metrics=$(k exec kafka-client -- curl --fail --silent --show-error \
    --connect-timeout 5 --max-time 20 http://extra-metrics:9404/metrics) &&
    awk '/^sova_last_successful_collection_timestamp_seconds[{ ]/ && $2 > 0 {ok=1}
         /^sova_collection_failures_total[{ ]/ {counter=1}
         END {exit !(ok && counter)}' <<<"$metrics"; then
    break
  fi
  (( SECONDS < deadline )) || { echo 'Extra Metrics collection unavailable.' >&2; exit 1; }
  sleep 5
done
echo 'Cluster Operator and Extra Metrics endpoints expose their own metric families.'
grep -E '^sova_(last_successful_collection_timestamp_seconds|collection_failures_total)[{ ]' <<<"$metrics"
