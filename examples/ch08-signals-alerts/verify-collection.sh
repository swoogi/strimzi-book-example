#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab
[[ $# == 1 && "$1" =~ ^[0-9]+$ ]] || {
  echo 'Usage: bash verify-collection.sh EXPECTED_LAG' >&2
  exit 2
}
expected=$1

# Compare the same evaluation instant through both query paths.
sample() {
  local endpoint=$1 query=$2
  k exec kafka-client -- curl --fail --silent --show-error \
    --connect-timeout 5 --max-time 20 --get "$endpoint/api/v1/query" \
    --data-urlencode "time=$timestamp" --data-urlencode "query=$query" |
    jq -ce 'select(.status == "success" and .data.resultType == "vector")
      | [.data.result[] | {labels:.metric,value:.value[1]}]
      | sort_by(.labels.job,.labels.instance)'
}

echo 'Checking delivery lag, scrape targets and Extra Metrics collection (timeout: 150s).'
deadline=$((SECONDS + 150))
proxy="$GRAFANA/api/datasources/proxy/uid/prometheus"
lag_query='sum(kafka_consumergroup_lag{consumergroup="delivery",topic="orders"})'
targets_query='up{job!="broken-target"}'
while :; do
  timestamp=$(date +%s)
  lag=$(sample "$PROMETHEUS" "$lag_query")
  targets=$(sample "$PROMETHEUS" "$targets_query")
  age=$(sample "$PROMETHEUS" 'time() - sova_last_successful_collection_timestamp_seconds{job="extra-metrics"}')
  failures=$(sample "$PROMETHEUS" 'increase(sova_collection_failures_total{job="extra-metrics"}[2m])')
  if jq -e --arg lag "$expected" 'length == 1 and .[0].value == $lag' <<<"$lag" >/dev/null &&
     jq -e 'all(.[]; .value == "1") and
       ([.[].labels.job] | sort) == ["extra-metrics","kafka-jmx","kafka-jmx","kafka-jmx",
         "kube-state-metrics","kubelet","prometheus","strimzi-operator"]' <<<"$targets" >/dev/null &&
     jq -e 'length == 1 and (.[0].value | tonumber | . >= 0 and . <= 90)' <<<"$age" >/dev/null &&
     jq -e 'length == 1 and .[0].value == "0"' <<<"$failures" >/dev/null &&
     [[ "$lag" == "$(sample "$proxy" "$lag_query")" &&
        "$targets" == "$(sample "$proxy" "$targets_query")" ]]; then
    break
  fi
  if (( SECONDS >= deadline )); then
    echo "Collection mismatch at $timestamp: lag=$lag targets=$targets age=$age failures=$failures" >&2
    exit 1
  fi
  sleep 5
done
echo "Prometheus and Grafana agree at $timestamp: delivery lag=$expected, eight healthy targets."
echo "Seconds since last successful collection: $age"
echo "Increase in collection failures over two minutes: $failures"
