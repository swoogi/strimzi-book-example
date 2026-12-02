#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

[[ $(k get configmap cutover-state -o jsonpath='{.data.decision}') == PROCEED ]] || {
  echo 'Cutover has not received a PROCEED decision.' >&2; exit 1;
}
[[ $(k get configmap cutover-state -o jsonpath='{.data.phase}') == ASSESSED_PROCEED ]] || {
  echo 'Final cutover assessment is not current.' >&2; exit 1;
}

echo 'Stopping MM2 only after the final source boundary and checkpoint mapping passed.'
k patch kafkamirrormaker2 orders-mirror --type=merge -p '{"spec":{"replicas":0}}'
bash "$LAB_DIR/wait-mm2-scaled.sh" 0
k patch configmap cutover-state --type=merge -p '{"data":{"phase":"CUTOVER_READY"}}' >/dev/null
echo 'CUTOVER_READY target_consume_allowed=true target_write_allowed=false'
