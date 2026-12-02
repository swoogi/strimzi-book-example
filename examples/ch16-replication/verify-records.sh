#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

mkdir -p "$LAB_DIR/.state/verify"
source_file="$LAB_DIR/.state/verify/source-records.txt"
target_file="$LAB_DIR/.state/verify/target-records.txt"
extract() {
  local side=$1 output
  output=$(bash "$LAB_DIR/inspect.sh" records "$side")
  printf '%s\n' "$output" | sed -n $'s/^Partition:\\([0-2]\\)\\tOffset:\\([0-9][0-9]*\\)\\t/\\1\\t\\2\\t/p' | sort
}
extract source > "$source_file"
extract target > "$target_file"
[[ $(wc -l < "$source_file" | tr -d ' ') == 12 ]] || { echo 'Expected 12 source records.' >&2; exit 1; }
diff -u "$source_file" "$target_file"
for event in $(seq -w 1 12); do
  grep -q "event-0$event" "$source_file" || { echo "Missing event-0$event." >&2; exit 1; }
done
cat "$source_file"
echo 'Verified all 12 key/value records, partitions, and offsets are identical.'
