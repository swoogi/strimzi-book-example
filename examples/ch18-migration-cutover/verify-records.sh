#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

stage=${1:-}
case "$stage" in
  initial) source_count=6; target_count=6; source_last=6; target_last=6; relation=equal ;;
  hold) source_count=9; target_count=6; source_last=9; target_last=6; relation=target-in-source ;;
  aligned) source_count=12; target_count=12; source_last=12; target_last=12; relation=equal ;;
  final) source_count=15; target_count=15; source_last=15; target_last=15; relation=equal ;;
  target-written) source_count=15; target_count=18; source_last=15; target_last=18; relation=source-in-target ;;
  *) echo 'Usage: bash verify-records.sh initial|hold|aligned|final|target-written' >&2; exit 1 ;;
esac

mkdir -p "$LAB_DIR/.state/verify"
extract() {
  local side=$1
  local output
  output=$(bash "$LAB_DIR/inspect.sh" records "$side")
  printf '%s\n' "$output" | sed -n $'s/^Partition:\\([0-2]\\)\\tOffset:\\([0-9][0-9]*\\)\\t/\\1\\t\\2\\t/p' | sort
}
extract source > "$LAB_DIR/.state/verify/source-records.txt"
extract target > "$LAB_DIR/.state/verify/target-records.txt"

expected=$'1 0 0 order-1001\n2 0 1 order-1004\n3 1 0 order-1003\n4 1 1 order-1006\n5 2 0 order-1009\n6 2 1 order-1015\n7 0 2 order-1007\n8 1 2 order-1008\n9 2 2 order-1020\n10 0 3 order-1011\n11 1 3 order-1010\n12 2 3 order-1015\n13 0 4 order-1007\n14 1 4 order-1008\n15 2 4 order-1020\n16 0 5 order-1011\n17 1 5 order-1010\n18 2 5 order-1015'
verify_side() {
  local side=$1 count=$2 last=$3 file
  file="$LAB_DIR/.state/verify/$side-records.txt"
  [[ $(wc -l < "$file" | tr -d ' ') == "$count" ]] || {
    cat "$file" >&2; echo "Expected $count $side records." >&2; exit 1;
  }
  while read -r number partition offset key; do
    (( number <= last )) || continue
    event=$(printf 'event-%03d' "$number")
    fixture=$(grep -h -F "\"event_id\":\"$event\"" \
      "$LAB_DIR/data/orders-initial.jsonl" "$LAB_DIR/data/orders-boundary-a.jsonl" \
      "$LAB_DIR/data/orders-rollback.jsonl" "$LAB_DIR/data/orders-boundary-b.jsonl" \
      "$LAB_DIR/data/orders-target-only.jsonl")
    [[ $(printf '%s\n' "$fixture" | wc -l | tr -d ' ') == 1 ]] || {
      echo "Expected one fixture line for $event." >&2; exit 1;
    }
    fixture_key=${fixture%%:*}; fixture_value=${fixture#*:}
    [[ "$fixture_key" == "$key" ]] || { echo "Fixture key mismatch for $event." >&2; exit 1; }
    awk -F '\t' -v p="$partition" -v o="$offset" -v k="$key" -v v="$fixture_value" \
      '$1==p && $2==o && $3==k && $4==v {found=1} END {exit !found}' "$file" || {
        echo "Missing $side record event=$event partition=$partition offset=$offset key=$key." >&2; exit 1;
      }
  done <<< "$expected"
}
verify_side source "$source_count" "$source_last"
verify_side target "$target_count" "$target_last"
case "$relation" in
  equal) diff -u "$LAB_DIR/.state/verify/source-records.txt" "$LAB_DIR/.state/verify/target-records.txt" ;;
  target-in-source)
    [[ -z $(comm -23 "$LAB_DIR/.state/verify/target-records.txt" "$LAB_DIR/.state/verify/source-records.txt") ]] ;;
  source-in-target)
    [[ -z $(comm -23 "$LAB_DIR/.state/verify/source-records.txt" "$LAB_DIR/.state/verify/target-records.txt") ]] ;;
esac
cat "$LAB_DIR/.state/verify/source-records.txt"
cat "$LAB_DIR/.state/verify/target-records.txt"
echo "RECORDS_VERIFIED stage=$stage source=$source_count target=$target_count relation=$relation"
