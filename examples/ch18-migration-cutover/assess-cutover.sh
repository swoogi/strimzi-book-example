#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

attempt=${1:-}
case "$attempt" in
  hold|final) ;;
  *) echo 'Usage: bash assess-cutover.sh hold|final' >&2; exit 1 ;;
esac

if [[ "$attempt" == hold ]]; then
  [[ $(k get configmap cutover-state \
    -o jsonpath='{.data.phase}') == FIRST_SOURCE_STOPPED ]] || {
    echo 'The first source boundary is not stopped.' >&2
    exit 1
  }
  bash "$LAB_DIR/wait-group.sh" source 2 inactive
  bash "$LAB_DIR/wait-group.sh" target 2 inactive
  bash "$LAB_DIR/wait-offsets.sh" source 3
  bash "$LAB_DIR/wait-offsets.sh" target 2
  bash "$LAB_DIR/verify-records.sh" hold
  hold_state='{"data":{"phase":"HOLD","decision":"HOLD",'
  hold_state+='"target_activity":"NONE"}}'
  k patch configmap cutover-state --type=merge \
    -p "$hold_state" >/dev/null
  echo 'DECISION=HOLD reason=target_missing_final_source_boundary'
  echo '  source_end=3 target_end=2 source_commit=2 target_commit=2'
  exit 0
fi

phase=$(k get configmap cutover-state -o jsonpath='{.data.phase}')
activity=$(k get configmap cutover-state -o jsonpath='{.data.target_activity}')
case "$phase:$activity" in
  FINAL_SOURCE_STOPPED:NONE|ASSESSING_FINAL:NONE|ASSESSED_PROCEED:NONE) ;;
  *) echo 'Final assessment is not allowed at the current phase.' >&2
     echo "Observed phase=$phase activity=$activity." >&2
     exit 1 ;;
esac
k patch configmap cutover-state --type=merge \
  -p '{"data":{"phase":"ASSESSING_FINAL","decision":"NONE"}}' >/dev/null
bash "$LAB_DIR/wait-group.sh" source 4 inactive
bash "$LAB_DIR/wait-group.sh" target 4 inactive
bash "$LAB_DIR/wait-offsets.sh" source 5
bash "$LAB_DIR/wait-offsets.sh" target 5
bash "$LAB_DIR/wait-checkpoint.sh" 4
bash "$LAB_DIR/verify-records.sh" final
k wait kafkauser/target-shipping kafkauser/target-writer \
  kafkauser/target-observer \
  --for=condition=Ready --timeout=90s
bash "$LAB_DIR/verify-target-access.sh"
[[ $(k get deployment source-producer -o jsonpath='{.spec.replicas}') == 0 ]]
[[ $(k get deployment source-consumer -o jsonpath='{.spec.replicas}') == 0 ]]
proceed_state='{"data":{"phase":"ASSESSED_PROCEED","decision":"PROCEED",'
proceed_state+='"target_activity":"NONE"}}'
k patch configmap cutover-state --type=merge \
  -p "$proceed_state" >/dev/null
echo 'DECISION=PROCEED source_end=5 source_commit=4'
echo '  checkpoint_source_next=4 target_next=4 target_end=5'
echo '  target_group=inactive'
