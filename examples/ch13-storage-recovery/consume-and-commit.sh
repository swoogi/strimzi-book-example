#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

count=${1:?Usage: bash consume-and-commit.sh COUNT EXPECTED_COMMITTED OUTPUT_FILE EXPECTED_RECORDS START_OFFSET}
expected_committed=${2:?Usage: bash consume-and-commit.sh COUNT EXPECTED_COMMITTED OUTPUT_FILE EXPECTED_RECORDS START_OFFSET}
output_file=${3:?Usage: bash consume-and-commit.sh COUNT EXPECTED_COMMITTED OUTPUT_FILE EXPECTED_RECORDS START_OFFSET}
expected_records=${4:?Usage: bash consume-and-commit.sh COUNT EXPECTED_COMMITTED OUTPUT_FILE EXPECTED_RECORDS START_OFFSET}
start_offset=${5:?Usage: bash consume-and-commit.sh COUNT EXPECTED_COMMITTED OUTPUT_FILE EXPECTED_RECORDS START_OFFSET}
[[ "$count" =~ ^[1-9][0-9]*$ && "$expected_committed" =~ ^[1-9][0-9]*$ ]]
[[ "$start_offset" =~ ^[0-9]+$ && -f "$expected_records" ]]
mkdir -p .state

k exec kafka-client -- timeout 90s /opt/kafka/bin/kafka-verifiable-consumer.sh \
  --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" --group-id "$GROUP" \
  --max-messages "$count" --reset-policy earliest --verbose \
  | tee ".state/$output_file"

record_count=$(jq -r 'select(.name=="record_data") | .offset' ".state/$output_file" | wc -l | tr -d ' ')
[[ "$record_count" -eq "$count" ]] || {
  echo "Expected $count consumed records, found $record_count." >&2
  exit 1
}

actual_records=$(mktemp)
expected_with_offsets=$(mktemp)
trap 'rm -f -- "$actual_records" "$expected_with_offsets"' EXIT
jq -r 'select(.name=="record_data") | [.offset,.value] | @tsv' \
  ".state/$output_file" > "$actual_records"
awk -v start="$start_offset" '{print start + NR - 1 "\t" $0}' \
  "$expected_records" > "$expected_with_offsets"
diff -u "$expected_with_offsets" "$actual_records"

deadline=$((SECONDS + 60))
while (( SECONDS < deadline )); do
  committed=$(k exec kafka-client -- /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server "$BOOTSTRAP" --describe --group "$GROUP" 2>/dev/null | \
    awk '$1=="fulfillment" && $2=="orders" && $3=="0" {print $4}')
  [[ "$committed" == "$expected_committed" ]] && break
  sleep 2
done
[[ "$committed" == "$expected_committed" ]] || {
  echo "Consumer position did not reach $expected_committed; actual=${committed:-missing}." >&2
  exit 1
}
printf 'consumed=%s offsets=%s-%s committed=%s\n' \
  "$record_count" "$start_offset" "$((start_offset + count - 1))" "$committed"
