#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

[[ $# -ge 2 && $# -le 3 ]] || {
  echo 'Usage: bash wait-alert.sh ALERT_NAME {pending|firing|inactive} [LABEL_MATCHER]' >&2
  exit 2
}
alert_name=$1
expected=$2
extra_matcher=${3:-}
[[ "$alert_name" =~ ^[A-Za-z][A-Za-z0-9_]+$ ]] || {
  echo "Invalid alert name: $alert_name" >&2
  exit 2
}
[[ "$expected" =~ ^(pending|firing|inactive)$ ]] || {
  echo "Invalid expected alert state: $expected" >&2
  exit 2
}
if [[ -n "$extra_matcher" && ! "$extra_matcher" =~ ^[a-zA-Z_][a-zA-Z0-9_]*=\"[a-zA-Z0-9_.-]+\"$ ]]; then
  echo "Invalid label matcher: $extra_matcher" >&2
  exit 2
fi

selector="alertname=\"$alert_name\""
extra_label=
extra_value=
if [[ -n "$extra_matcher" ]]; then
  selector+=",$extra_matcher"
  extra_label=${extra_matcher%%=*}
  extra_value=${extra_matcher#*=}
  extra_value=${extra_value#\"}
  extra_value=${extra_value%\"}
fi
case "$alert_name" in
  DeliveryLag) underlying='sum(kafka_consumergroup_lag{consumergroup="delivery",topic="orders"})' ;;
  BrokerPVCFreeSpaceLow) underlying="kubelet_volume_stats_available_bytes{namespace=\"kafka\",$extra_matcher} / kubelet_volume_stats_capacity_bytes{namespace=\"kafka\",$extra_matcher}" ;;
  KafkaExporterScrapeFailed) underlying='up{job="kafka-exporter"}' ;;
  KafkaExporterTargetMissing) underlying='absent_over_time(up{job="kafka-exporter"}[1m])' ;;
  *) underlying= ;;
esac
last_state=
assert_rule_loaded() {
  local rules
  rules=$(k exec kafka-client -- curl --fail --silent --show-error --max-time 20 "$PROMETHEUS/api/v1/rules")
  jq -e --arg name "$alert_name" '.status == "success" and ([.data.groups[].rules[] | select(.name == $name)] | length > 0 and all(.[]; .health == "ok"))' <<<"$rules" >/dev/null || {
    echo "Alert rule is missing or unhealthy: $alert_name" >&2; return 1;
  }
  echo "Rule remains loaded and healthy: $alert_name"
}
deadline=$((SECONDS + 210))
while :; do
  response=$(bash query.sh "ALERTS{$selector}")
  jq -e '
    .status == "success"
    and .data.resultType == "vector"
    and (.data.result | type == "array")
    and all(.data.result[];
      (.metric | type == "object")
      and (.value | type == "array" and length == 2)
      and (.value[0] | type == "number")
      and .value[1] == "1"
      and (.metric.alertstate == "pending" or .metric.alertstate == "firing"))
  ' <<<"$response" >/dev/null || {
    echo "Invalid Prometheus alert response for $selector" >&2
    jq . <<<"$response" >&2 || true
    exit 1
  }
  jq -e --arg name "$alert_name" --arg label "$extra_label" --arg value "$extra_value" '
    all(.data.result[];
      .metric.alertname == $name
      and ($label == "" or .metric[$label] == $value))
  ' <<<"$response" >/dev/null || {
    echo "Prometheus returned an unexpected alert label set for $selector" >&2
    jq '.data.result' <<<"$response" >&2
    exit 1
  }
  states=$(jq -r '.data.result[].metric.alertstate' <<<"$response" | sort -u | paste -sd, -)
  count=$(jq '.data.result | length' <<<"$response")
  if [[ "$states/$count" != "$last_state" ]]; then
    printf 'Observed at %s: ' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    jq -c . <<<"$response"
    if [[ -n "$underlying" ]]; then
      sample=$(bash query.sh "$underlying")
      jq -e '.status == "success" and .data.resultType == "vector" and (.data.result | type == "array") and all(.data.result[]; .value[1] | test("^-?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]+)?$"))' <<<"$sample" >/dev/null
      printf 'Underlying %s: ' "$underlying"
      jq -c . <<<"$sample"
    fi
    last_state="$states/$count"
  fi
  if [[ "$expected" == inactive && "$count" -eq 0 ]]; then
    assert_rule_loaded
    echo "$alert_name state verified: inactive"
    exit 0
  fi
  if [[ "$count" -eq 1 && "$states" == "$expected" ]]; then
    assert_rule_loaded
    echo "$alert_name state verified: $expected (series=$count)"
    exit 0
  fi
  if (( SECONDS >= deadline )); then
    echo "Timed out waiting for $alert_name=$expected; states=${states:-inactive} series=$count" >&2
    exit 1
  fi
  sleep 5
done
