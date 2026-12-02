#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

[[ $(k get configmap cutover-state -o jsonpath='{.data.decision}') == HOLD ]] || {
  echo 'This check requires decision=HOLD.' >&2; exit 1;
}
before_source=$(bash "$LAB_DIR/inspect.sh" ends source)
before_target=$(bash "$LAB_DIR/inspect.sh" ends target)

set +e
consume_output=$(bash "$LAB_DIR/consume-target.sh" 2>&1); consume_status=$?
write_output=$(bash "$LAB_DIR/write-target.sh" 2>&1); write_status=$?
set -e
printf '%s\n' "$consume_output"
printf '%s\n' "$write_output"
[[ "$consume_status" == 1 && "$write_status" == 1 ]] || {
  echo "Expected both target actions to be refused with status 1; consume=$consume_status write=$write_status." >&2
  exit 1
}
[[ "$before_source" == "$(bash "$LAB_DIR/inspect.sh" ends source)" ]]
[[ "$before_target" == "$(bash "$LAB_DIR/inspect.sh" ends target)" ]]
bash "$LAB_DIR/check-group.sh" source 2 inactive
bash "$LAB_DIR/check-group.sh" target 2 inactive
bash "$LAB_DIR/verify-records.sh" hold
echo 'HOLD_GATES_VERIFIED target_consume=refused target_write=refused kafka_state=unchanged'
