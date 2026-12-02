#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

decision=$(k get configmap cutover-state -o jsonpath='{.data.decision}')
phase=$(k get configmap cutover-state -o jsonpath='{.data.phase}')
activity=$(k get configmap cutover-state -o jsonpath='{.data.target_activity}')
if [[ "$decision:$phase:$activity" != PROCEED:CUTOVER_READY:NONE ]]; then
  echo "TARGET_CONSUME_REFUSED decision=$decision phase=$phase target_activity=$activity" >&2
  exit 1
fi
bash "$LAB_DIR/check-group.sh" target 4 inactive >/dev/null

echo 'Consuming the three expected boundary-B events on the target and committing next offset 5.'
set +e
output=$(k exec kafka-client -- timeout 120 /opt/kafka/bin/kafka-verifiable-consumer.sh \
  --bootstrap-server "$target_bootstrap" --command-config "$target_shipping_config" \
  --topic legacy.orders --group-id shipping --max-messages 3 \
  --reset-policy none --verbose 2>&1)
status=$?
set -e
printf '%s\n' "$output"
[[ "$status" == 0 ]] || { echo "Target consumer failed or timed out (status $status)." >&2; exit "$status"; }
for expected in '0 event-013' '1 event-014' '2 event-015'; do
  read -r partition event <<< "$expected"
  line=$(printf '%s\n' "$output" | grep '"name":"record_data"' |
    grep "\"partition\":$partition" | grep '"offset":4' || true)
  [[ "$line" == *"$event"* ]] || {
    echo "Missing expected target record: partition=$partition offset=4 event=$event" >&2; exit 1;
  }
done
commit_lines=$(printf '%s\n' "$output" | grep '"name":"offsets_committed"')
for partition in 0 1 2; do
  printf '%s\n' "$commit_lines" | grep -Eq "\"partition\":$partition,\"offset\":5([,}])" || {
    echo "Missing target committed next offset 5 for partition $partition." >&2; exit 1;
  }
done
bash "$LAB_DIR/check-group.sh" target 5 inactive
k patch configmap cutover-state --type=merge \
  -p '{"data":{"phase":"TARGET_CONSUMED","target_activity":"CONSUMED"}}' >/dev/null
echo 'TARGET_CONSUMED events=event-013,event-014,event-015 committed_next=5 external_business_result=not_verified'
