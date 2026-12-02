#!/usr/bin/env bash
set -Eeuo pipefail
LAB_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CLUSTER=strimzi-ch10-capacity
source "$LAB_DIR/../common/lab-runtime.sh"
source "$LAB_DIR/prometheus-response.sh"
prepare_operator
k apply -f manifests/metrics.yaml
prepare_kafka
k apply -f manifests/topic.yaml
k wait kafkatopic/orders --for=condition=Ready --timeout=180s
k create configmap prometheus-config --from-file=monitoring/prometheus.yml
k apply -f manifests/prometheus.yaml
k rollout status deployment/prometheus --timeout=180s
echo 'Waiting for three scrape targets, with brokers 0 and 1 up (120s).'
end=$((SECONDS + 120))
last_result=
while true; do
  result=$(k exec kafka-client -- sh -c '
    curl "$@" 2>&1
    curl_status=$?
    printf "\n__CH10_CURL_EXIT__=%s\n" "$curl_status"
  ' sh --max-time 10 -fsSG \
    --data-urlencode 'query=count(up{job="kafka"}) == 3 and count(up{job="kafka"} == 1) == 2' \
    http://prometheus:9090/api/v1/query)
  last_result=$result
  if prometheus_baseline_ready "$result"; then
    prometheus_response_body "$result"
    break
  fi
  (( SECONDS < end )) || {
    printf '%s\n' "$last_result" >&2
    echo 'Expected scrape baseline was not observed.' >&2
    exit 1
  }
  sleep 2
done
finish_setup
