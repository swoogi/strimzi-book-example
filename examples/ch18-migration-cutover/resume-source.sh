#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

decision=$(k get configmap cutover-state -o jsonpath='{.data.decision}')
phase=$(k get configmap cutover-state -o jsonpath='{.data.phase}')
activity=$(k get configmap cutover-state -o jsonpath='{.data.target_activity}')
if [[ "$decision:$phase:$activity" != HOLD:HOLD:NONE ]]; then
  echo "RETURN_REFUSED decision=$decision phase=$phase target_activity=$activity reason=target_side_effect_or_invalid_phase" >&2
  exit 1
fi
bash "$LAB_DIR/check-group.sh" source 2 inactive >/dev/null
bash "$LAB_DIR/check-group.sh" target 2 inactive >/dev/null
bash "$LAB_DIR/wait-offsets.sh" source 3 >/dev/null
bash "$LAB_DIR/wait-offsets.sh" target 2 >/dev/null

echo 'Reconfiguring the teaching clients for the rollback batch and committed next offset 4.'
k set env deployment/source-producer \
  START_FILE=/data/orders-rollback.jsonl START_BEFORE=3 START_AFTER=4 \
  STOP_FILE=/data/orders-boundary-b.jsonl STOP_BEFORE=4 STOP_AFTER=5
k set env deployment/source-consumer STOP_BEFORE=4
k scale deployment/source-producer --replicas=1
k rollout status deployment/source-producer --timeout=180s
bash "$LAB_DIR/wait-app-log.sh" source-producer 'BATCH_ACKNOWLEDGED label=start'
bash "$LAB_DIR/wait-offsets.sh" source 4
k scale deployment/source-consumer --replicas=1
k rollout status deployment/source-consumer --timeout=180s
bash "$LAB_DIR/wait-app-log.sh" source-consumer 'CONSUMER_WAITING committed=4'
bash "$LAB_DIR/wait-group.sh" source 4 active
k patch kafkamirrormaker2 orders-mirror --type=merge -p '{"spec":{"replicas":1}}'
bash "$LAB_DIR/wait-mm2.sh"
bash "$LAB_DIR/wait-offsets.sh" target 4
bash "$LAB_DIR/wait-checkpoint.sh" 4
bash "$LAB_DIR/wait-group.sh" target 4 inactive
bash "$LAB_DIR/verify-records.sh" aligned
k patch configmap cutover-state --type=merge \
  -p '{"data":{"phase":"RETURNED","decision":"NONE","target_activity":"NONE"}}' >/dev/null
echo 'SOURCE_RETURNED source_end=4 source_commit=4 source_clients=active target_end=4 target_commit=4'
