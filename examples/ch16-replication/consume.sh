#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

side=${1:-}
phase=${2:-}
case "$side:$phase" in
  source:initial)
    bootstrap=$source_bootstrap; config=$source_shipping_config; topic=orders; count=6; before=0; after=2
    expected=$'0 0 order-1001 event-001\n0 1 order-1004 event-002\n1 0 order-1003 event-003\n1 1 order-1006 event-004\n2 0 order-1009 event-005\n2 1 order-1015 event-006' ;;
  source:resume)
    bootstrap=$source_bootstrap; config=$source_shipping_config; topic=orders; count=3; before=2; after=3
    expected=$'0 2 order-1007 event-007\n1 2 order-1008 event-008\n2 2 order-1020 event-009' ;;
  target:final)
    bootstrap=$target_bootstrap; config=$target_shipping_config; topic=legacy.orders; count=3; before=3; after=4
    expected=$'0 3 order-1011 event-010\n1 3 order-1010 event-011\n2 3 order-1015 event-012' ;;
  *) echo 'Usage: bash consume.sh source initial|source resume|target final' >&2; exit 1 ;;
esac

if [[ "$before" != 0 ]]; then
  bash "$LAB_DIR/check-group.sh" "$side" "$before" inactive >/dev/null
fi
echo "Consuming and explicitly committing $count records: cluster=$side group=shipping phase=$phase."
set +e
output=$(k exec kafka-client -- timeout 120 /opt/kafka/bin/kafka-verifiable-consumer.sh \
  --bootstrap-server "$bootstrap" --command-config "$config" \
  --topic "$topic" --group-id shipping \
  --max-messages "$count" --reset-policy earliest --verbose 2>&1)
status=$?
set -e
printf '%s\n' "$output"
[[ "$status" == 0 ]] || { echo "Consumer failed or timed out (status $status)." >&2; exit "$status"; }
records=$(printf '%s\n' "$output" | grep -c '"name":"record_data"')
commits=$(printf '%s\n' "$output" | grep -c '"name":"offsets_committed"')
[[ "$records" == "$count" && "$commits" -ge 1 ]] || {
  echo "Expected $count record_data events and at least one offsets_committed event; found $records and $commits." >&2
  exit 1
}
while read -r partition offset key event; do
  line=$(printf '%s\n' "$output" | grep '"name":"record_data"' | grep "\"partition\":$partition" | grep "\"offset\":$offset" | grep "\"key\":\"$key\"" || true)
  [[ "$line" == *"$event"* ]] || { echo "Missing expected record: partition=$partition offset=$offset key=$key event=$event." >&2; exit 1; }
done <<< "$expected"
commit_lines=$(printf '%s\n' "$output" | grep '"name":"offsets_committed"')
for partition in 0 1 2; do
  printf '%s\n' "$commit_lines" | grep -Eq "\"partition\":$partition,\"offset\":$after([,}])" || {
    echo "Missing committed next offset: partition=$partition offset=$after." >&2
    exit 1
  }
done
bash "$LAB_DIR/check-group.sh" "$side" "$after" inactive
