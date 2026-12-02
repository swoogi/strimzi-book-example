#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
case "${1:-}" in
  replicas)
    k exec kafka-client -- /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server commerce-kafka-kafka-bootstrap:9092 \
      --describe --topic orders
    ;;
  proposal)
    [[ "${2:-}" == add-broker-3 || "${2:-}" == remove-broker-3 ]] || {
      echo 'Expected add-broker-3 or remove-broker-3.' >&2; exit 1;
    }
    k get kafkarebalance "$2" -o yaml
    echo 'Per-broker proposal data:'
    k get configmap "$2" -o jsonpath='{.data.brokerLoad\.json}{"\n"}'
    ;;
  metrics)
    for query in 'up{job="kafka"}' \
      'kafka_server_replicamanager_underreplicatedpartitions' \
      'sum(rate(kafka_server_brokertopicmetrics_messagesinpersec_total[1m]))'; do
      printf '\nPromQL: %s\n' "$query"
      k exec kafka-client -- curl --max-time 10 -fsSG \
        --data-urlencode "query=$query" http://prometheus:9090/api/v1/query
      printf '\n'
    done
    ;;
  *) echo 'Usage: bash inspect.sh replicas|proposal NAME|metrics' >&2; exit 1 ;;
esac
