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
  --connect-timeout 5 --max-time 20 http://kafka-exporter:9404/metrics)
grep -Eq '^kafka_exporter_|^go_' <<<"$source_metrics" || {
  echo 'The Kafka Exporter source endpoint is unavailable.' >&2
  exit 1
}

deadline=$((SECONDS + 150))
while :; do
  exporter_response=$(bash query.sh 'up{job="kafka-exporter"}')
  jq -e '.status == "success" and .data.resultType == "vector" and (.data.result | type == "array") and all(.data.result[]; .metric.job == "kafka-exporter" and (.value[1] == "0" or .value[1] == "1"))' <<<"$exporter_response" >/dev/null || { echo 'Invalid exporter query response.' >&2; exit 1; }
  exporter_count=$(jq '.data.result | length' <<<"$exporter_response")
  exporter_value=$(jq -r '.data.result[0].value[1] // empty' <<<"$exporter_response")
  missing_value=$(bash query-value.sh \
    'absent_over_time(up{job="kafka-exporter"}[1m])' 2>/dev/null || true)
  other_healthy=$(bash query-value.sh 'count(up{job!="kafka-exporter"} == 1)' 2>/dev/null || true)
  ready=$(k get kafka "$KAFKA_CLUSTER" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')
  active_exporter_targets=unknown
  if [[ "$expected" == missing ]]; then
    targets_response=$(k exec kafka-client -- curl --fail --silent --show-error \
      --connect-timeout 5 --max-time 20 "$PROMETHEUS/api/v1/targets")
    jq -e '.status == "success" and (.data.activeTargets | type == "array")' \
      <<<"$targets_response" >/dev/null || { echo 'Invalid targets response.' >&2; exit 1; }
    active_exporter_targets=$(jq '[.data.activeTargets[] | select(.labels.job == "kafka-exporter")] | length' <<<"$targets_response")
  fi
  if [[ "$other_healthy" == 7 && "$ready" == True ]]; then
    case "$expected" in
      failed) [[ "$exporter_count" -eq 1 && "$exporter_value" == 0 ]] && break ;;
      missing) [[ "$active_exporter_targets" -eq 0 && "$missing_value" == 1 ]] && break ;;
      healthy) [[ "$exporter_count" -eq 1 && "$exporter_value" == 1 ]] && break ;;
    esac
  fi
  if (( SECONDS >= deadline )); then
    echo "Timed out waiting for scrape state $expected: exporter_count=$exporter_count value=$exporter_value other_healthy=$other_healthy Ready=$ready" >&2
    exit 1
  fi
  sleep 5
done

case "$expected" in
  failed)
    bash wait-alert.sh KafkaExporterScrapeFailed firing
    bash wait-alert.sh KafkaExporterTargetMissing inactive
    ;;
  missing)
    bash wait-alert.sh KafkaExporterTargetMissing firing
    bash wait-alert.sh KafkaExporterScrapeFailed inactive
    ;;
  healthy)
    bash wait-alert.sh KafkaExporterScrapeFailed inactive
    bash wait-alert.sh KafkaExporterTargetMissing inactive
    lag=$(bash query-value.sh \
      'sum(kafka_consumergroup_lag{consumergroup="delivery",topic="orders"})')
    [[ "$lag" == 0 ]] || {
      echo "Kafka Exporter lag did not recover to zero: $lag" >&2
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
echo "Scrape state: $expected; exporter samples=$exporter_count value=${exporter_value:-absent} other healthy targets=$other_healthy"
if [[ "$expected" == missing ]]; then
  echo "Active exporter targets: $active_exporter_targets; absent_over_time[1m]: $missing_value"
  echo 'Instant up may retain an older sample within the lookback window.'
fi
echo 'Kafka Exporter source endpoint: available on 9404'
echo "Kafka Ready: $ready; under-replicated partitions: $under_replicated"
