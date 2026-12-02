#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

expected=${1:-}
[[ "$expected" =~ ^(firing|resolved)$ ]] || {
  echo 'Usage: bash verify-space-state.sh {firing|resolved}' >&2
  exit 2
}

BASELINE=results/space-baseline.tsv
[[ -f "$BASELINE" && ! -L "$BASELINE" ]] || {
  echo 'The storage baseline is missing or unsafe.' >&2
  exit 1
}
IFS='|' read -r pvc baseline_capacity baseline_used baseline_available < "$BASELINE"
[[ "$pvc" == data-0-commerce-kafka-brokers-0 ]] || {
  echo "Unexpected baseline PVC: $pvc" >&2
  exit 1
}

deadline=$((SECONDS + 180))
while :; do
  capacity=$(bash query-value.sh "kubelet_volume_stats_capacity_bytes{namespace=\"kafka\",persistentvolumeclaim=\"$pvc\"}" 2>/dev/null || true)
  used=$(bash query-value.sh "kubelet_volume_stats_used_bytes{namespace=\"kafka\",persistentvolumeclaim=\"$pvc\"}" 2>/dev/null || true)
  available=$(bash query-value.sh "kubelet_volume_stats_available_bytes{namespace=\"kafka\",persistentvolumeclaim=\"$pvc\"}" 2>/dev/null || true)
  if [[ "$capacity" =~ ^[0-9]+$ && "$used" =~ ^[0-9]+$ && "$available" =~ ^[0-9]+$ ]]; then
    ratio=$(awk -v a="$available" -v c="$capacity" 'BEGIN {printf "%.6f", a/c}')
    if awk -v r="$ratio" 'BEGIN {exit !(r < 0.95)}' && [[ "$expected" == firing &&
          "$capacity" -eq "$baseline_capacity" &&
          $((used - baseline_used)) -ge 62914560 &&
          $((baseline_available - available)) -ge 62914560 ]]; then
      break
    fi
    if awk -v r="$ratio" 'BEGIN {exit !(r >= 0.95)}' && [[ "$expected" == resolved &&
          "$capacity" -eq "$baseline_capacity" &&
          "$used" -le $((baseline_used + 16777216)) &&
          "$available" -ge $((baseline_available - 16777216)) ]]; then
      break
    fi
  fi
  if (( SECONDS >= deadline )); then
    echo "Timed out waiting for PVC state $expected: capacity=$capacity used=$used available=$available" >&2
    exit 1
  fi
  sleep 5
done

if [[ "$expected" == firing ]]; then
  bash wait-alert.sh BrokerPVCFreeSpaceLow firing \
    'persistentvolumeclaim="data-0-commerce-kafka-brokers-0"'
  other=$(bash query.sh \
    'ALERTS{alertname="BrokerPVCFreeSpaceLow",persistentvolumeclaim="data-0-commerce-kafka-brokers-1"}')
  jq -e '.status == "success" and .data.resultType == "vector" and (.data.result | type == "array" and length == 0)' <<<"$other" >/dev/null || {
    echo 'The untouched broker-1 PVC also has an active free-space alert.' >&2
    exit 1
  }
else
  bash wait-alert.sh BrokerPVCFreeSpaceLow inactive \
    'persistentvolumeclaim="data-0-commerce-kafka-brokers-0"'
  rm -f -- "$BASELINE"
fi

ratio=$(awk -v a="$available" -v c="$capacity" 'BEGIN {printf "%.6f", a/c}')
under_replicated=$(bash query-value.sh \
  'sum(kafka_server_replicamanager_underreplicatedpartitions)')
[[ "$under_replicated" == 0 ]] || {
  echo "Under-replicated partitions changed during the space scenario: $under_replicated" >&2
  exit 1
}
echo "PVC state $expected: pvc=$pvc capacity=$capacity used=$used available=$available ratio=$ratio"
echo "PVC delta from baseline: used=$((used - baseline_used)) available=$((available - baseline_available))"
echo "Under-replicated partitions: $under_replicated"
