#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

phase=${1:?Usage: bash verify-traffic.sh PHASE [PREVIOUS_PHASE]}
previous=${2:-}
[[ "$phase" =~ ^[a-z0-9-]+$ && ( -z "$previous" || "$previous" =~ ^[a-z0-9-]+$ ) ]] || {
  echo 'Phase names may contain lowercase letters, digits, and hyphens only.' >&2
  exit 2
}

mkdir -p .state
producer_tmp=$(mktemp)
consumer_tmp=$(mktemp)
produced_tmp=$(mktemp)
consumed_tmp=$(mktemp)
consumed_counts_tmp=$(mktemp)
matched_consumed_tmp=$(mktemp)
trap 'rm -f -- "$producer_tmp" "$consumer_tmp" "$produced_tmp" "$consumed_tmp" "$consumed_counts_tmp" "$matched_consumed_tmp"' EXIT

deadline=$((SECONDS + 180))
while (( SECONDS < deadline )); do
  k logs deployment/upgrade-producer > "$producer_tmp"
  k logs deployment/upgrade-consumer > "$consumer_tmp"
  awk -F'|' '/^PRODUCED\|upgrade-[0-9]{6}\|[0-9]+\|/ {print $2 "\t" $3 "\t" $4}' "$producer_tmp" \
    | sort -u > "$produced_tmp"
  awk -F'|' '/^CONSUMED\|[0-9]+\|/ {print $3}' "$consumer_tmp" | \
    jq -Rr 'fromjson? | select(.event_id? | type=="string") |
      select(.event_id | test("^upgrade-[0-9]{6}$")) |
      [.event_id, @json] | @tsv' | sort > "$consumed_counts_tmp"
  sort -u "$consumed_counts_tmp" > "$consumed_tmp"
  produced_count=$(wc -l < "$produced_tmp" | tr -d ' ')
  consumed_count=$(wc -l < "$consumed_tmp" | tr -d ' ')
  missing=$(comm -23 <(cut -f1 "$produced_tmp") <(cut -f1 "$consumed_tmp") | wc -l | tr -d ' ')
  if [[ "$produced_count" -ge 3 && "$missing" -eq 0 ]]; then
    if [[ -z "$previous" ]]; then
      break
    fi
    [[ -f ".state/$previous-traffic.tsv" ]] || {
      echo "Previous traffic snapshot is missing: $previous" >&2
      exit 1
    }
    previous_count=$(awk -F'\t' 'NR==1 {print $2}' ".state/$previous-traffic.tsv")
    (( produced_count > previous_count )) && break
  fi
  sleep 3
done

[[ "$produced_count" -ge 3 && "$missing" -eq 0 ]] || {
  echo "Traffic did not converge: produced=$produced_count consumed=$consumed_count missing=$missing" >&2
  tail -30 "$producer_tmp" >&2
  tail -30 "$consumer_tmp" >&2
  exit 1
}
if [[ -n "$previous" ]]; then
  previous_count=$(awk -F'\t' 'NR==1 {print $2}' ".state/$previous-traffic.tsv")
  (( produced_count > previous_count )) || {
    echo "No newly acknowledged event since $previous: previous=$previous_count current=$produced_count" >&2
    exit 1
  }
fi

producer_lines=$(grep -c '^PRODUCED|' "$producer_tmp" || true)
[[ "$producer_lines" -eq "$produced_count" ]] || {
  echo "Duplicate producer acknowledgments detected: lines=$producer_lines unique=$produced_count" >&2
  exit 1
}
duplicate_consumed=$(join -j 1 <(cut -f1 "$produced_tmp") \
  <(cut -f1 "$consumed_counts_tmp" | uniq -c | awk '{print $2 "\t" $1}') | \
  awk '$2!=1 {duplicates++} END {print duplicates+0}')
[[ "$duplicate_consumed" -eq 0 ]] || {
  echo "Duplicate consumed events detected for acknowledged IDs: $duplicate_consumed" >&2
  exit 1
}
last_expected=$(printf 'upgrade-%06d' "$((produced_count - 1))")
last_actual=$(tail -1 "$produced_tmp" | cut -f1)
[[ "$last_actual" == "$last_expected" ]] || {
  echo "Producer sequence has a gap: expected_last=$last_expected actual_last=$last_actual" >&2
  exit 1
}

join -j 1 <(cut -f1,3 "$produced_tmp") "$consumed_tmp" > "$matched_consumed_tmp"
payload_mismatch=$(awk -F'\t' '$2!=$3 {bad++} END {print bad+0}' "$matched_consumed_tmp")
[[ "$payload_mismatch" -eq 0 ]] || {
  echo "Consumed payload differs from the acknowledged payload: mismatches=$payload_mismatch" >&2
  exit 1
}

traffic_pods=$(k get pod -l 'app in (upgrade-producer,upgrade-consumer)' -o json | jq -r '
  [.items[] | select(.metadata.deletionTimestamp == null) |
   [.metadata.labels.app, .metadata.uid,
    ([.status.containerStatuses[].restartCount] | add | tostring)]] |
  sort_by(.[0])[] | @tsv')
[[ $(printf '%s\n' "$traffic_pods" | grep -c .) -eq 2 ]]
printf '%s\n' "$traffic_pods" > ".state/$phase-traffic-pods.tsv"
awk -F'\t' '$3!=0 {bad++} END {exit bad+0}' ".state/$phase-traffic-pods.tsv"
if [[ -n "$previous" ]]; then
  cmp ".state/$previous-traffic-pods.tsv" ".state/$phase-traffic-pods.tsv"
fi

k exec kafka-client -- /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server "$BOOTSTRAP" --describe --group upgrade-observer \
  > ".state/$phase-consumer-group.txt"
group_partitions=$(awk '$2=="orders" && $3~/^[0-9]+$/ {rows++; if ($6!~/^[0-9]+$/ || $6>1) bad++} END {print rows+0 " " bad+0}' \
  ".state/$phase-consumer-group.txt")
read -r group_rows group_bad <<<"$group_partitions"
[[ "$group_rows" -eq 3 && "$group_bad" -eq 0 ]] || {
  echo "Consumer group did not converge to lag <= 1 on all partitions: rows=$group_rows bad=$group_bad" >&2
  cat ".state/$phase-consumer-group.txt" >&2
  exit 1
}
awk '$2=="orders" && $3~/^[0-9]+$/ {
  printf "consumer_group topic=%s partition=%s current=%s end=%s lag=%s\n",$2,$3,$4,$5,$6
}' ".state/$phase-consumer-group.txt"

if [[ -n "$previous" ]]; then
  # Measure only this phase: from the last acknowledgment of the previous phase onward.
  last_previous_time=$(tail -1 ".state/$previous-produced.tsv" | cut -f2)
  max_gap=$(tail -n +"$((previous_count + 1))" "$produced_tmp" | awk -F'\t' -v previous="$last_previous_time" \
    '{gap=$2-previous; if(gap>max) max=gap; previous=$2} END {print max+0}')
else
  max_gap=$(awk -F'\t' 'NR==1 {previous=$2; next} {gap=$2-previous; if(gap>max) max=gap; previous=$2} END {print max+0}' "$produced_tmp")
fi
failed_count=$(grep -c '^PRODUCE_FAILED|' "$producer_tmp" || true)
[[ "$failed_count" -eq 0 && "$max_gap" -le "$MAX_ACK_GAP_SECONDS" ]] || {
  echo "Traffic exceeded the lab continuity limit: failed=$failed_count max_gap=$max_gap limit=$MAX_ACK_GAP_SECONDS" >&2
  exit 1
}
printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$phase" "$produced_count" "$consumed_count" "$missing" "$failed_count" "$max_gap" \
  > ".state/$phase-traffic.tsv"
cp "$produced_tmp" ".state/$phase-produced.tsv"
cp "$consumed_tmp" ".state/$phase-consumed.tsv"
printf 'phase=%s acknowledged=%s consumed_unique=%s missing=%s duplicates=%s failed_attempts=%s max_ack_gap_s=%s client_restarts=0\n' \
  "$phase" "$produced_count" "$consumed_count" "$missing" "$duplicate_consumed" "$failed_count" "$max_gap"
