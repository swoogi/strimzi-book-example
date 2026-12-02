#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab
before=$(bash query-value.sh 'prometheus_config_last_reload_success_timestamp_seconds')
identity=$(km get pod -l app=prometheus -o jsonpath='{.items[0].metadata.uid}/{.items[0].status.containerStatuses[0].restartCount}')
process=$(bash query-value.sh 'process_start_time_seconds{job="prometheus"}')
echo 'Waiting for the exact projected rules file (timeout: 180s).'
deadline=$((SECONDS + 180))
while ! km exec deployment/prometheus -- cat /etc/prometheus/rules/rules.yml | cmp - monitoring/rules.yml; do
  (( SECONDS < deadline )) || { echo 'Rule projection timed out.' >&2; exit 1; }
  sleep 3
done
km exec deployment/prometheus -- promtool check rules /etc/prometheus/rules/rules.yml
km exec deployment/prometheus -- sh -c 'kill -HUP 1'
deadline=$((SECONDS + 90))
while :; do
  after=$(bash query-value.sh 'prometheus_config_last_reload_success_timestamp_seconds')
  success=$(bash query-value.sh 'prometheus_config_last_reload_successful')
  rules=$(k exec kafka-client -- curl --fail --silent --show-error --max-time 20 "$PROMETHEUS/api/v1/rules")
  if [[ "$success" == 1 ]] && awk -v b="$before" -v a="$after" 'BEGIN {exit !(a>b)}' &&
     jq -e '.status == "success" and ([.data.groups[].rules[]] | length == 7) and all(.data.groups[].rules[]; .health == "ok")' <<<"$rules" >/dev/null; then
    break
  fi
  (( SECONDS < deadline )) || { echo 'New successful rule reload/evaluation was not observed.' >&2; exit 1; }
  sleep 3
done
[[ "$identity" == "$(km get pod -l app=prometheus -o jsonpath='{.items[0].metadata.uid}/{.items[0].status.containerStatuses[0].restartCount}')" &&
   "$process" == "$(bash query-value.sh 'process_start_time_seconds{job="prometheus"}')" ]] || {
  echo 'Prometheus restarted during rule loading.' >&2; exit 1;
}
echo "Rule reload: timestamp=$before -> $after successful=$success; Pod/process unchanged."
jq -c '[.data.groups[].rules[] | {name,health,state}]' <<<"$rules"
