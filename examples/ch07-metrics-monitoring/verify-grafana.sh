#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab
command -v jq >/dev/null || {
  echo 'Required command not found: jq' >&2
  exit 1
}

health=$(k exec kafka-client -- curl --fail --silent --show-error \
  --connect-timeout 5 --max-time 20 "$GRAFANA/api/health")
jq -e '.database == "ok"' <<<"$health" >/dev/null

dashboard=$(k exec kafka-client -- curl --fail --silent --show-error \
  --connect-timeout 5 --max-time 20 \
  "$GRAFANA/api/dashboards/uid/commerce-kafka-observation")
jq -e '
  .dashboard.title == "Commerce Kafka Observation"
  and ([.dashboard.panels[]
    | select(.title == "Delivery lag")
    | select(.targets[0].expr == "sum(kafka_consumergroup_lag{consumergroup=\"delivery\",topic=\"orders\"})")
    | select(.targets[0].legendFormat == "delivery / orders")
    | select(.fieldConfig.defaults.unit == "short")] | length == 1)
  and ([.dashboard.panels[]
    | select(.title == "Under-replicated partitions")
    | select(.targets[0].expr == "kafka_server_replicamanager_underreplicatedpartitions")
    | select(.fieldConfig.defaults.unit == "short")] | length == 1)
  and ([.dashboard.panels[]
    | select(.title == "Broker PVC free inodes")
    | select(.targets[0].expr == "kubelet_volume_stats_inodes_free{namespace=\"kafka\",persistentvolumeclaim=~\"data-0-commerce-kafka-brokers-.*\"}")
    | select(.fieldConfig.defaults.unit == "none")
    | select(.fieldConfig.defaults.decimals == 0)] | length == 1)
  and ([.dashboard.panels[]
    | select(.title == "Broker PVC capacity")
    | select(.targets[0].expr == "kubelet_volume_stats_capacity_bytes{namespace=\"kafka\",persistentvolumeclaim=~\"data-0-commerce-kafka-brokers-.*\"}")
    | select(.targets[0].legendFormat == "{{persistentvolumeclaim}}")
    | select(.fieldConfig.defaults.unit == "bytes")
    | select(.fieldConfig.defaults.min == 0)
    | select(.options.legend.displayMode == "table")
    | select(.options.legend.calcs == ["lastNotNull"])] | length == 1)
  and ([.dashboard.panels[]
    | select(.title == "Local-path control: volume stats unavailable")
    | select(.targets[0].expr == "kubelet_volume_stats_capacity_bytes{namespace=\"monitoring\",persistentvolumeclaim=\"local-path-control\"}")
    | select(.fieldConfig.defaults.unit == "bytes")
    | select(.fieldConfig.defaults.min == 0)] | length == 1)
' <<<"$dashboard" >/dev/null

query='kubelet_volume_stats_capacity_bytes{namespace="kafka",persistentvolumeclaim=~"data-0-commerce-kafka-brokers-.*"}'
timestamp=$(date +%s)
direct=$(k exec kafka-client -- curl --fail --silent --show-error \
  --connect-timeout 5 --max-time 20 --get \
  "$PROMETHEUS/api/v1/query" \
  --data-urlencode "query=$query" --data-urlencode "time=$timestamp")
through_grafana=$(k exec kafka-client -- curl --fail --silent --show-error \
  --connect-timeout 5 --max-time 20 --get \
  "$GRAFANA/api/datasources/proxy/uid/prometheus/api/v1/query" \
  --data-urlencode "query=$query" --data-urlencode "time=$timestamp")
normalize='select(.status == "success")
  | select(.data.resultType == "vector")
  | [.data.result[]
      | {namespace: .metric.namespace,
         persistentvolumeclaim: .metric.persistentvolumeclaim,
         value: .value[1]}]
  | sort_by(.persistentvolumeclaim)'
direct_normalized=$(jq -ce "$normalize" <<<"$direct")
grafana_normalized=$(jq -ce "$normalize" <<<"$through_grafana")
[[ $(jq 'length' <<<"$direct_normalized") -eq 2 ]] || {
  echo 'The Prometheus query did not return exactly two broker PVCs.' >&2
  jq . <<<"$direct" >&2
  exit 1
}
jq -e 'all(.[]; .namespace == "kafka")
  and all(.[]; (.persistentvolumeclaim | test("^data-0-commerce-kafka-brokers-[01]$")))' \
  <<<"$direct_normalized" >/dev/null
[[ "$direct_normalized" == "$grafana_normalized" ]] || {
  echo 'Grafana data source proxy and direct Prometheus query differ at the same timestamp.' >&2
  exit 1
}

echo "Grafana dashboard and Prometheus data source are ready at timestamp $timestamp."
echo 'The broker PVC capacity query returned the same two series through Prometheus and Grafana.'
jq . <<<"$grafana_normalized"

bash verify-collection.sh 2
