#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

event_id=${1:?Usage: bash verify-roundtrip.sh EVENT_ID PHASE}
event_phase=${2:?Usage: bash verify-roundtrip.sh EVENT_ID PHASE}
[[ "$event_id" =~ ^[a-z0-9-]+$ && "$event_phase" =~ ^[a-z0-9-]+$ ]] || {
  echo 'EVENT_ID and PHASE may contain lowercase letters, digits, and hyphens only.' >&2
  exit 2
}

k exec -i kafka-client -- bash -s -- "$event_id" "$event_phase" <<'REMOTE'
set -Eeuo pipefail
event_id=$1
event_phase=$2
scram_bootstrap=commerce-kafka-kafka-bootstrap:9093
mtls_bootstrap=commerce-kafka-kafka-bootstrap:9094
topic=orders
bin=/opt/kafka/bin

if before_output=$("$bin/kafka-get-offsets.sh" --bootstrap-server "$scram_bootstrap" \
    --command-config /tmp/security/observer.properties --topic "$topic" | sort -t: -k2,2n); then
  :
else
  before_exit=$?
  echo "Initial offset query failed: exit=$before_exit" >&2
  exit "$before_exit"
fi
mapfile -t before_rows <<<"$before_output"
[[ ${#before_rows[@]} -eq 3 && "${before_rows[0]}" =~ ^orders:0:[0-9]+$ && \
  "${before_rows[1]}" =~ ^orders:1:[0-9]+$ && "${before_rows[2]}" =~ ^orders:2:[0-9]+$ ]]
printf 'before_offsets=%s\n' "${before_rows[*]}"
printf '{"event":"%s","phase":"%s"}\n' "$event_id" "$event_phase" | \
  "$bin/kafka-console-producer.sh" --bootstrap-server "$scram_bootstrap" \
    --command-config /tmp/security/writer.properties --topic "$topic"
if after_output=$("$bin/kafka-get-offsets.sh" --bootstrap-server "$scram_bootstrap" \
    --command-config /tmp/security/observer.properties --topic "$topic" | sort -t: -k2,2n); then
  :
else
  after_exit=$?
  echo "Final offset query failed: exit=$after_exit" >&2
  exit "$after_exit"
fi
mapfile -t after_rows <<<"$after_output"
[[ ${#after_rows[@]} -eq 3 && "${after_rows[0]}" =~ ^orders:0:[0-9]+$ && \
  "${after_rows[1]}" =~ ^orders:1:[0-9]+$ && "${after_rows[2]}" =~ ^orders:2:[0-9]+$ ]]
printf 'after_offsets=%s\n' "${after_rows[*]}"

changed_partition=
changed_offset=
change_count=0
for index in "${!before_rows[@]}"; do
  IFS=: read -r before_topic before_partition before_offset <<<"${before_rows[$index]}"
  IFS=: read -r after_topic after_partition after_offset <<<"${after_rows[$index]}"
  [[ "$before_topic" == "$after_topic" && "$before_partition" == "$after_partition" ]]
  delta=$((after_offset - before_offset))
  if (( delta == 1 )); then
    changed_partition=$before_partition
    changed_offset=$before_offset
    change_count=$((change_count + 1))
  elif (( delta != 0 )); then
    echo "Unexpected offset delta: partition=$before_partition delta=$delta" >&2
    exit 1
  fi
done
[[ $change_count -eq 1 ]] || {
  echo "Expected one partition to advance by one; changed partitions=$change_count" >&2
  exit 1
}

consume_err=$(mktemp)
trap 'rm -f -- "$consume_err"' EXIT
if record=$("$bin/kafka-console-consumer.sh" --bootstrap-server "$mtls_bootstrap" \
    --command-config /tmp/security/reader.properties --topic "$topic" \
    --partition "$changed_partition" --offset "$changed_offset" \
    --max-messages 1 --timeout-ms 30000 2>"$consume_err"); then
  :
else
  consume_exit=$?
  cat "$consume_err" >&2
  exit "$consume_exit"
fi
expected=$(printf '{"event":"%s","phase":"%s"}' "$event_id" "$event_phase")
[[ "$record" == "$expected" ]] || {
  echo "Unexpected record: $record" >&2
  exit 1
}
printf 'verified_partition=%s verified_offset=%s record=%s\n' \
  "$changed_partition" "$changed_offset" "$record"
REMOTE
