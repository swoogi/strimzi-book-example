#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

decision=$(k get configmap cutover-state -o jsonpath='{.data.decision}')
phase=$(k get configmap cutover-state -o jsonpath='{.data.phase}')
activity=$(k get configmap cutover-state -o jsonpath='{.data.target_activity}')
if [[ "$decision:$phase:$activity" != PROCEED:TARGET_CONSUMED:CONSUMED ]]; then
  echo "TARGET_WRITE_REFUSED decision=$decision phase=$phase target_activity=$activity" >&2
  exit 1
fi
bash "$LAB_DIR/wait-offsets.sh" source 5 >/dev/null
bash "$LAB_DIR/wait-offsets.sh" target 5 >/dev/null

echo 'Writing three target-only events after target consumption is committed.'
k exec -i kafka-client -- /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server "$target_bootstrap" --command-config /tmp/client/target-writer.properties \
  --topic legacy.orders --sync --reader-property parse.key=true \
  --reader-property key.separator=: < "$LAB_DIR/data/orders-target-only.jsonl"
bash "$LAB_DIR/wait-offsets.sh" target 6
bash "$LAB_DIR/wait-offsets.sh" source 5
bash "$LAB_DIR/verify-records.sh" target-written
k patch configmap cutover-state --type=merge \
  -p '{"data":{"phase":"TARGET_WRITTEN","target_activity":"CONSUMED_AND_WRITTEN"}}' >/dev/null
echo 'TARGET_ONLY_CONFIRMED events=event-016,event-017,event-018 source_absent=true source_end=5 target_end=6'
