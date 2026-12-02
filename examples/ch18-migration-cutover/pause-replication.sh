#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

phase=$(k get configmap cutover-state -o jsonpath='{.data.phase}')
[[ "$phase" == SOURCE_ACTIVE ]] || { echo "Expected phase SOURCE_ACTIVE, observed $phase." >&2; exit 1; }

echo 'Injecting the pre-target failure by pausing only the MM2 workers.'
k patch kafkamirrormaker2 orders-mirror --type=merge -p '{"spec":{"replicas":0}}'
bash "$LAB_DIR/wait-mm2-scaled.sh" 0
k patch configmap cutover-state --type=merge -p '{"data":{"phase":"REPLICATION_PAUSED"}}' >/dev/null
