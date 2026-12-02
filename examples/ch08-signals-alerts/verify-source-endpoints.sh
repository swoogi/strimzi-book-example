#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

operator=$(k exec kafka-client -- curl --fail --silent --show-error \
  --connect-timeout 5 --max-time 20 http://operator-metrics:8080/metrics)
grep -q '^strimzi_reconciliations_total' <<<"$operator"

exporter=$(k exec kafka-client -- curl --fail --silent --show-error \
  --connect-timeout 5 --max-time 20 http://kafka-exporter:9404/metrics)
grep -Eq '^kafka_exporter_|^go_' <<<"$exporter"
show_all=$(k get deployment commerce-kafka-kafka-exporter \
  -o jsonpath='{range .spec.template.spec.containers[0].env[?(@.name=="KAFKA_EXPORTER_OFFSET_SHOW_ALL")]}{.value}{end}')
[[ "$show_all" == true ]] || {
  echo "Kafka Exporter show-all-offsets is not enabled: $show_all" >&2
  exit 1
}
echo 'Cluster Operator and Kafka Exporter endpoints expose their own metric families.'
echo 'Kafka Exporter show-all-offsets: true'
