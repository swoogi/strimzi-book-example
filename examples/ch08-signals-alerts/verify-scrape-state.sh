#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

expected=${1:-}
[[ "$expected" =~ ^(failed|missing|healthy)$ ]] || {
  echo 'Usage: bash verify-scrape-state.sh {failed|missing|healthy}' >&2
  exit 2
}

source_metrics=$(k exec kafka-client -- curl --fail --silent --show-error \
  --connect-timeout 5 --max-time 20 http://extra-metrics:9404/metrics)
grep -Eq '^sova_last_successful_collection_timestamp_seconds[{ ]' <<<"$source_metrics" || {
  echo 'The Extra Metrics source endpoint is unavailable.' >&2
  exit 1
}

deadline=$((SECONDS + 150))
while :; do
  extra_metrics_response=$(bash query.sh 'up{job="extra-metrics"}')
  jq -e '.status == "success" and .data.resultType == "vector" and (.data.result | type == "array") and all(.data.result[]; .metric.job == "extra-metrics" and (.value[1] == "0" or .value[1] == "1"))' <<<"$extra_metrics_response" >/dev/null || { echo 'Invalid extra_metrics query response.' >&2; exit 1; }
  extra_metrics_count=$(jq '.data.result | length' <<<"$extra_metrics_response")
  extra_metrics_value=$(jq -r '.data.result[0].value[1] // empty' <<<"$extra_metrics_response")
  missing_value=$(bash query-value.sh \
    'absent_over_time(up{job="extra-metrics"}[1m])' 2>/dev/null || true)
  other_healthy=$(bash query-value.sh 'count(up{job!="extra-metrics"} == 1)' 2>/dev/null || true)
  ready=$(k get kafka "$KAFKA_CLUSTER" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')
  active_extra_metrics_targets=unknown
  if [[ "$expected" == missing ]]; then
    targets_response=$(k exec kafka-client -- curl --fail --silent --show-error \
      --connect-timeout 5 --max-time 20 "$PROMETHEUS/api/v1/targets")
    jq -e '.status == "success" and (.data.activeTargets | type == "array")' \
      <<<"$targets_response" >/dev/null || { echo 'Invalid targets response.' >&2; exit 1; }
    active_extra_metrics_targets=$(jq '[.data.activeTargets[] | select(.labels.job == "extra-metrics")] | length' <<<"$targets_response")
  fi
  if [[ "$other_healthy" == 7 && "$ready" == True ]]; then
    case "$expected" in
      failed) [[ "$extra_metrics_count" -eq 1 && "$extra_metrics_value" == 0 ]] && break ;;
      missing) [[ "$active_extra_metrics_targets" -eq 0 && "$missing_value" == 1 ]] && break ;;
      healthy) [[ "$extra_metrics_count" -eq 1 && "$extra_metrics_value" == 1 ]] && break ;;
    esac
  fi
  if (( SECONDS >= deadline )); then
    echo "Timed out waiting for scrape state $expected: extra_metrics_count=$extra_metrics_count value=$extra_metrics_value other_healthy=$other_healthy Ready=$ready" >&2
    exit 1
  fi
  sleep 5
done

case "$expected" in
  failed)
    bash wait-alert.sh ExtraMetricsScrapeFailed firing
    bash wait-alert.sh ExtraMetricsTargetMissing inactive
    ;;
  missing)
    bash wait-alert.sh ExtraMetricsTargetMissing firing
    bash wait-alert.sh ExtraMetricsScrapeFailed inactive
    ;;
  healthy)
    bash wait-alert.sh ExtraMetricsScrapeFailed inactive
    bash wait-alert.sh ExtraMetricsTargetMissing inactive
    bash wait-alert.sh ExtraMetricsStale inactive
    bash wait-alert.sh ExtraMetricsCollectionFailing inactive
    bash verify-collection.sh 0
    lag=$(bash query-value.sh \
      'sum(kafka_consumergroup_lag{consumergroup="delivery",topic="orders"})')
    [[ "$lag" == 0 ]] || {
      echo "Extra Metrics lag did not recover to zero: $lag" >&2
      exit 1
    }
    ;;
esac

under_replicated=$(bash query-value.sh \
  'sum(kafka_server_replicamanager_underreplicatedpartitions)')
[[ "$under_replicated" == 0 ]] || {
  echo "Under-replicated partitions changed during the scrape scenario: $under_replicated" >&2
  exit 1
}
echo "Scrape state: $expected; extra_metrics samples=$extra_metrics_count value=${extra_metrics_value:-absent} other healthy targets=$other_healthy"
if [[ "$expected" == missing ]]; then
  echo "Active extra_metrics targets: $active_extra_metrics_targets; absent_over_time[1m]: $missing_value"
  echo 'Instant up may retain an older sample within the lookback window.'
fi
echo 'Extra Metrics source endpoint: available on 9404'
echo "Kafka Ready: $ready; under-replicated partitions: $under_replicated"
