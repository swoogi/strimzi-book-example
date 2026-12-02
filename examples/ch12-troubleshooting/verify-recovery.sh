#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab
before=${1:?Usage: bash verify-recovery.sh BEFORE_LABEL AFTER_LABEL}
after=${2:?Usage: bash verify-recovery.sh BEFORE_LABEL AFTER_LABEL}
before_dir=".state/traffic-$before"
[[ -f "$before_dir/acked.tsv" ]] || {
  echo "Missing before-state: $before_dir" >&2
  exit 1
}
after_dir=".state/traffic-$after"
[[ ! -e "$after_dir" ]] || {
  echo "After-state already exists: $after_dir" >&2
  exit 1
}
before_count=$(wc -l <"$before_dir/acked.tsv" | tr -d ' ')

for attempt in $(seq 1 30); do
  producer_pod=$(k get pods -l app=diagnostic-producer --field-selector=status.phase=Running \
    --sort-by=.metadata.creationTimestamp -o name | tail -1)
  current_count=$(k logs "$producer_pod" | awk -F'|' '$1=="ACK" {count++} END {print count+0}')
  if (( current_count > before_count )); then
    break
  fi
  if (( attempt == 30 )); then
    echo 'No newly acknowledged event appeared after recovery within 60 seconds.' >&2
    exit 1
  fi
  sleep 2
done
bash verify-traffic.sh "$after" >/dev/null
comm -13 "$before_dir/acked.tsv" "$after_dir/acked.tsv" >"$after_dir/new-acked.tsv"

if [[ -n $(cut -d'|' -f1 "$after_dir/acked.tsv" | uniq -d) ]]; then
  echo 'Duplicate acknowledged event IDs detected.' >&2
  exit 1
fi
if [[ -n $(cut -d'|' -f1 "$after_dir/consumed.tsv" | uniq -d) ]]; then
  echo 'Duplicate consumed event IDs detected.' >&2
  exit 1
fi
cmp -s "$after_dir/acked.tsv" "$after_dir/consumed.tsv" || {
  echo 'Acknowledged and consumed ID/payload sets differ after recovery.' >&2
  exit 1
}
new_count=$(wc -l <"$after_dir/new-acked.tsv" | tr -d ' ')
printf 'recovery_before=%s recovery_after=%s new_acknowledged_and_consumed=%s duplicates=0 missing=0 payload_mismatches=0\n' \
  "$before" "$after" "$new_count"
