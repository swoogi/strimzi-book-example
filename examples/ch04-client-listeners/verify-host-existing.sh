#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

input=data/internal-orders.txt
count=$(awk 'NF { count++ } END { print count+0 }' "$input")
[[ "$count" -gt 0 ]] || { echo "Input file has no records: $input" >&2; exit 1; }
offset_output=$("$HOST_PYTHON" host-client.py end-offset)
printf '%s\n' "$offset_output"
end=${offset_output##*:}
[[ "$end" =~ ^[0-9]+$ && "$end" -ge "$count" ]] || {
  echo "Invalid host end offset: $offset_output" >&2
  exit 1
}
start=$((end - count))
"$HOST_PYTHON" host-client.py consume "$input" "$start"
echo "Host read verified for the latest internal records: offset_range=[$start,$end)"
