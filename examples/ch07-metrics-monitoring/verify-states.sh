#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab
command -v jq >/dev/null || {
  echo 'Required command not found: jq' >&2
  exit 1
}

empty_result() {
  local response
  response=$(bash query.sh "$1")
  jq -e '.status == "success"
    and .data.resultType == "vector"
    and (.data.result | length) == 0' <<<"$response" >/dev/null
}

deadline=$((SECONDS + 180))
while :; do
  broken=$(bash query-value.sh 'up{job="broken-target"}' 2>/dev/null || true)
  kubelet=$(bash query-value.sh 'up{job="kubelet"}' 2>/dev/null || true)
  mapping=$(bash query-value.sh 'count(kube_pod_spec_volumes_persistentvolumeclaims_info{namespace="monitoring",persistentvolumeclaim="local-path-control"})' 2>/dev/null || true)
  broker_stats=$(bash query-value.sh 'count(kubelet_volume_stats_capacity_bytes{namespace="kafka",persistentvolumeclaim=~"data-0-commerce-kafka-brokers-.*"})' 2>/dev/null || true)
  if [[ "$broken" == 0 && "$kubelet" == 1 && "$mapping" == 1 && "$broker_stats" == 2 ]]; then
    break
  fi
  if (( SECONDS >= deadline )); then
    echo "Timed out waiting for diagnostic states: broken=$broken kubelet=$kubelet mapping=$mapping broker_stats=$broker_stats" >&2
    exit 1
  fi
  sleep 5
done

empty_result 'up{job="not-configured"}' || {
  echo 'The no-target example unexpectedly has a time series.' >&2
  exit 1
}
empty_result 'kubelet_volume_stats_capacity_bytes{namespace="monitoring",persistentvolumeclaim="local-path-control"}' || {
  echo 'The local-path comparison PVC unexpectedly exposes volume statistics.' >&2
  exit 1
}
zero=$(bash query-value.sh 'sum(kafka_server_replicamanager_underreplicatedpartitions)')
[[ "$zero" == 0 ]] || {
  echo "Expected a real zero for under-replicated partitions: $zero" >&2
  exit 1
}

echo 'No target: up{job="not-configured"} has no series.'
echo 'Failed collection: up{job="broken-target"}=0.'
echo 'Supported zero: under-replicated partitions=0.'
echo 'Missing in this lab: the Bound and mapped local-path-control PVC has no kubelet volume-stat series.'
