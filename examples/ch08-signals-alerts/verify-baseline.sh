#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

[[ $# -eq 0 || ( $# -eq 1 && "$1" == --collectors-only ) ]] || {
  echo "Usage: bash verify-baseline.sh [--collectors-only]" >&2
  exit 2
}

deadline=$((SECONDS + 180))
while :; do
  healthy=$(bash query-value.sh \
    'count(up{job=~"kafka-jmx|kafka-exporter|strimzi-operator|kube-state-metrics|kubelet|prometheus"} == 1)' \
    2>/dev/null || true)
  capacities=$(bash query-value.sh \
    'count(kubelet_volume_stats_capacity_bytes{namespace="kafka",persistentvolumeclaim=~"data-0-commerce-kafka-brokers-.*"})' \
    2>/dev/null || true)
  ratio=$(bash query-value.sh \
    'min(kubelet_volume_stats_available_bytes{namespace="kafka",persistentvolumeclaim=~"data-0-commerce-kafka-brokers-.*"} / kubelet_volume_stats_capacity_bytes{namespace="kafka",persistentvolumeclaim=~"data-0-commerce-kafka-brokers-.*"})' \
    2>/dev/null || true)
  if [[ "$healthy" == 8 && "$capacities" == 2 && "$ratio" =~ ^0[.]9[6-9] ]]; then
    break
  fi
  if (( SECONDS >= deadline )); then
    echo "Timed out waiting for baseline targets and PVC stats: healthy=$healthy capacities=$capacities ratio=$ratio" >&2
    exit 1
  fi
  sleep 5
done

under_replicated=$(bash query-value.sh \
  'sum(kafka_server_replicamanager_underreplicatedpartitions)')
[[ "$under_replicated" == 0 ]] || {
  echo "Unexpected under-replicated partition total: $under_replicated" >&2
  exit 1
}
alerts=$(bash query.sh 'ALERTS')
jq -e '.status == "success" and .data.resultType == "vector" and (.data.result | type == "array" and length == 0)' <<<"$alerts" >/dev/null || {
  echo 'The baseline has an active alert.' >&2
  jq '.data.result' <<<"$alerts" >&2
  exit 1
}
rules=$(k exec kafka-client -- curl --fail --silent --show-error --max-time 20 "$PROMETHEUS/api/v1/rules")
if [[ "${1:-}" == --collectors-only ]]; then
  jq -e '.status == "success" and (.data.groups | type == "array" and length == 0)' <<<"$rules" >/dev/null
  echo 'Loaded alert rules: 0 (reader configuration is still required).'
else
  jq -e '.status == "success" and ([.data.groups[].rules[]] | length == 7) and all(.data.groups[].rules[]; .health == "ok" and .state == "inactive")' <<<"$rules" >/dev/null
  km exec deployment/prometheus -- promtool check rules /etc/prometheus/rules/rules.yml
  echo 'Loaded alert rules: 7, health=ok, state=inactive.'
fi

echo "Healthy expected targets: $healthy"
echo "Broker PVC capacity series: $capacities"
echo "Minimum broker PVC available ratio: $ratio"
echo "Under-replicated partitions: $under_replicated"
echo 'Active alerts: 0'
