#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

deadline=$((SECONDS + 180))
while :; do
  healthy=$(bash query-value.sh 'count(up{job=~"kafka-jmx|kafka-exporter|strimzi-operator|kube-state-metrics|kubelet|prometheus"} == 1)' 2>/dev/null || true)
  lag=$(bash query-value.sh 'sum(kafka_consumergroup_lag{consumergroup="delivery",topic="orders"})' 2>/dev/null || true)
  if [[ "$healthy" == 8 && "$lag" == 2 ]]; then
    break
  fi
  if (( SECONDS >= deadline )); then
    echo "Timed out waiting for eight healthy targets and delivery lag 2: targets=$healthy lag=$lag" >&2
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
operator_series=$(bash query-value.sh 'count(strimzi_reconciliations_total)')
[[ "$operator_series" =~ ^[0-9]+$ && "$operator_series" -gt 0 ]] || {
  echo "Cluster Operator reconciliation series are missing: $operator_series" >&2
  exit 1
}

echo "Healthy expected targets: $healthy"
echo "Delivery lag: $lag"
echo "Under-replicated partitions: $under_replicated"
echo "Cluster Operator reconciliation series: $operator_series"
bash query.sh 'up'
