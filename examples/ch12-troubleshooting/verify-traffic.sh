#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab
label=${1:-current}
[[ "$label" =~ ^[a-z0-9][a-z0-9-]*$ ]] || {
  echo 'Label must contain lowercase letters, numbers, and hyphens.' >&2
  exit 1
}

state_dir=".state/traffic-$label"
mkdir -p "$state_dir"

for attempt in $(seq 1 30); do
  producer_pod=$(k get pods -l app=diagnostic-producer --field-selector=status.phase=Running \
    --sort-by=.metadata.creationTimestamp -o name | tail -1)
  consumer_pod=$(k get pods -l app=diagnostic-consumer --field-selector=status.phase=Running \
    --sort-by=.metadata.creationTimestamp -o name | tail -1)
  [[ -n "$producer_pod" && -n "$consumer_pod" ]] || {
    echo 'Traffic pods are not running.' >&2
    exit 1
  }
  k logs "$producer_pod" >"$state_dir/producer.log"
  k logs "$consumer_pod" >"$state_dir/consumer.log"
  awk -F'|' '$1=="ACK" {print $2"|"$4}' "$state_dir/producer.log" | sort >"$state_dir/acked.tsv"
  awk -F'|' '$1=="CONSUMED" && $3 ~ /^\{/ {print $3}' "$state_dir/consumer.log" | \
    jq -Rr 'fromjson | .event_id + "|" + (tojson)' | sort >"$state_dir/consumed.tsv"
  ack_count=$(wc -l <"$state_dir/acked.tsv" | tr -d ' ')
  if k exec kafka-client -- /opt/kafka/bin/kafka-consumer-groups.sh \
      --bootstrap-server "$BOOTSTRAP" --describe --group diagnostic-observer \
      >"$state_dir/group.tsv" 2>/dev/null; then
    current=$(awk '$2=="orders" && $3==0 {print $4}' "$state_dir/group.tsv")
    end=$(awk '$2=="orders" && $3==0 {print $5}' "$state_dir/group.tsv")
    lag=$(awk '$2=="orders" && $3==0 {print $6}' "$state_dir/group.tsv")
  else
    current= end= lag=
  fi
  if (( ack_count >= 3 )) && cmp -s "$state_dir/acked.tsv" "$state_dir/consumed.tsv" \
      && [[ "$current" =~ ^[0-9]+$ && "$end" =~ ^[0-9]+$ && "$lag" == 0 ]] \
      && (( current == end )); then
    break
  fi
  if (( attempt == 30 )); then
    echo 'Acknowledged and consumed event sets did not converge within 60 seconds.' >&2
    exit 1
  fi
  sleep 2
done

if [[ -n $(cut -d'|' -f1 "$state_dir/acked.tsv" | uniq -d) ]]; then
  echo 'Duplicate acknowledged event IDs detected.' >&2
  exit 1
fi
if [[ -n $(cut -d'|' -f1 "$state_dir/consumed.tsv" | uniq -d) ]]; then
  echo 'Duplicate consumed event IDs detected.' >&2
  exit 1
fi
if ! awk -F'|' '$1=="ACK" {if ($4 !~ /^\{"event_id":"diagnostic-[^"]+","type":"order-created"\}$/) exit 1}' \
    "$state_dir/producer.log"; then
  echo 'Unexpected acknowledged payload detected.' >&2
  exit 1
fi

retry_count=$(awk -F'|' '$1=="RETRY" {count++} END {print count+0}' "$state_dir/producer.log")
printf 'traffic_label=%s acknowledged=%s consumed=%s duplicates=0 missing=0 payload_mismatches=0 retries=%s committed=%s end=%s lag=%s\n' \
  "$label" "$ack_count" "$ack_count" "$retry_count" "$current" "$end" "$lag"
