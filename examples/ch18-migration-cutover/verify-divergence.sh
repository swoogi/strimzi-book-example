#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

[[ $(k get configmap cutover-state -o jsonpath='{.data.phase}') == TARGET_WRITTEN ]] || {
  echo 'Target-only write has not been verified.' >&2; exit 1;
}
before_source=$(bash "$LAB_DIR/inspect.sh" ends source)
before_target=$(bash "$LAB_DIR/inspect.sh" ends target)

set +e
output=$(bash "$LAB_DIR/resume-source.sh" 2>&1); status=$?
set -e
printf '%s\n' "$output"
[[ "$status" == 1 ]] || { echo "Expected source return refusal status 1; observed $status." >&2; exit 1; }
printf '%s\n' "$output" | grep -F 'RETURN_REFUSED' >/dev/null
[[ "$before_source" == "$(bash "$LAB_DIR/inspect.sh" ends source)" ]]
[[ "$before_target" == "$(bash "$LAB_DIR/inspect.sh" ends target)" ]]
bash "$LAB_DIR/check-group.sh" source 4 inactive
bash "$LAB_DIR/check-group.sh" target 5 inactive
bash "$LAB_DIR/verify-records.sh" target-written
echo 'RETURN_REQUIRES_RECONCILIATION reverse_replication_or_business_adjustment=not_executed kafka_state=unchanged'
