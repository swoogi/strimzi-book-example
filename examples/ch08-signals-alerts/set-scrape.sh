#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

mode=${1:-}
case "$mode" in
  fail) ;;
  omit) ;;
  drop-used) ;;
  drop-all) ;;
  restore) ;;
  *)
    echo 'Usage: bash set-scrape.sh {fail|omit|drop-used|drop-all|restore}' >&2
    exit 2
    ;;
esac

temporary=$(mktemp)
projected_file=$(mktemp)
remove_temporary() {
  rm -f -- "$temporary" "$projected_file"
}
trap remove_temporary EXIT

reload_before=$(bash query-value.sh \
  'prometheus_config_last_reload_success_timestamp_seconds')
process_start_before=$(bash query-value.sh 'process_start_time_seconds{job="prometheus"}')
prometheus_pod=$(km get pod -l app=prometheus -o jsonpath='{.items[0].metadata.name}')
pod_uid_before=$(km get pod "$prometheus_pod" -o jsonpath='{.metadata.uid}')
restarts_before=$(km get pod "$prometheus_pod" \
  -o jsonpath='{.status.containerStatuses[?(@.name=="prometheus")].restartCount}')

case "$mode" in
  fail)
    sed 's#kafka-exporter.kafka.svc:9404#kafka-exporter.kafka.svc:9405#' \
      monitoring/prometheus.yml > "$temporary"
    ;;
  omit)
    awk '
      /  - job_name: kafka-exporter/ {skip=1; next}
      skip && /  - job_name: strimzi-operator/ {skip=0}
      !skip {print}
    ' monitoring/prometheus.yml > "$temporary"
    ;;
  drop-used|drop-all)
    if [[ "$mode" == drop-used ]]; then
      metric_pattern=used
    else
      metric_pattern='(capacity|used|available)'
    fi
    awk -v metric_pattern="$metric_pattern" '
      /^  - job_name: kubelet$/ {kubelet_count++}
      /^  - job_name: prometheus$/ {
        prometheus_count++
        print "    metric_relabel_configs:"
        print "      - source_labels: [__name__, namespace, persistentvolumeclaim]"
        print "        separator: \";\""
        print "        regex: \"kubelet_volume_stats_" metric_pattern "_bytes;kafka;data-0-commerce-kafka-brokers-0\""
        print "        action: drop"
      }
      {print}
      END {if (kubelet_count != 1 || prometheus_count != 1) exit 1}
    ' monitoring/prometheus.yml > "$temporary"
    ;;
  restore)
    cp -- monitoring/prometheus.yml "$temporary"
    ;;
esac

case "$mode" in
  fail)
    [[ $(grep -c -- 'kafka-exporter.kafka.svc:9405' "$temporary") -eq 1 &&
       $(grep -c -- 'kafka-exporter.kafka.svc:9404' "$temporary") -eq 0 ]]
    ;;
  omit)
    [[ $(grep -c -- 'job_name: kafka-exporter' "$temporary") -eq 0 &&
       $(grep -c -- 'job_name: strimzi-operator' "$temporary") -eq 1 ]]
    ;;
  drop-used|drop-all)
    [[ $(grep -c -- 'metric_relabel_configs:' "$temporary") -eq 1 &&
       $(grep -c -- 'action: drop' "$temporary") -eq 1 ]] &&
      grep -Fq -- "kubelet_volume_stats_${metric_pattern}_bytes;kafka;data-0-commerce-kafka-brokers-0" "$temporary"
    ;;
  restore)
    cmp -- monitoring/prometheus.yml "$temporary"
    ;;
esac || {
  echo "Could not construct the exact Prometheus config for mode $mode." >&2
  exit 1
}

echo "Applying Prometheus scrape mode: $mode."
kubectl --context "$CONTEXT" -n monitoring create configmap prometheus-config \
  --from-file="prometheus.yml=$temporary" --dry-run=client -o yaml |
  kubectl --context "$CONTEXT" -n monitoring apply -f -

echo 'Waiting for the exact projected config (timeout: 180s), then validating and reloading Prometheus.'
deadline=$((SECONDS + 180))
while :; do
  if km exec deployment/prometheus -- cat /etc/prometheus/prometheus.yml > "$projected_file" &&
     cmp -s -- "$temporary" "$projected_file"; then
    km exec deployment/prometheus -- \
      promtool check config /etc/prometheus/prometheus.yml
    km exec deployment/prometheus -- sh -c 'kill -HUP 1'
    break
  fi
  if (( SECONDS >= deadline )); then
    echo 'Timed out waiting for the Prometheus ConfigMap projection.' >&2
    exit 1
  fi
  sleep 2
done

deadline=$((SECONDS + 60))
while :; do
  reload=$(bash query-value.sh 'prometheus_config_last_reload_successful' 2>/dev/null || true)
  reload_after=$(bash query-value.sh \
    'prometheus_config_last_reload_success_timestamp_seconds' 2>/dev/null || true)
  if [[ "$reload" == 1 && "$reload_after" =~ ^[0-9]+([.][0-9]+)?$ ]] &&
     awk -v before="$reload_before" -v after="$reload_after" \
       'BEGIN {exit !(after > before)}'; then
    break
  fi
  if (( SECONDS >= deadline )); then
    echo "Prometheus did not report a successful reload: $reload" >&2
    exit 1
  fi
  sleep 2
done
pod_uid_after=$(km get pod "$prometheus_pod" -o jsonpath='{.metadata.uid}')
restarts_after=$(km get pod "$prometheus_pod" \
  -o jsonpath='{.status.containerStatuses[?(@.name=="prometheus")].restartCount}')
process_start_after=$(bash query-value.sh 'process_start_time_seconds{job="prometheus"}')
[[ "$pod_uid_after" == "$pod_uid_before" &&
   "$restarts_after" == "$restarts_before" &&
   "$process_start_after" == "$process_start_before" ]] || {
  echo 'Prometheus restarted while applying the scrape mode.' >&2
  exit 1
}
echo "Prometheus reload verified for scrape mode $mode."
echo "Reload timestamp advanced: $reload_before -> $reload_after; Pod and process identity stayed unchanged."
