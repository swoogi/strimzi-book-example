#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

decision=$(k get configmap cutover-state -o jsonpath='{.data.decision}')
phase=$(k get configmap cutover-state -o jsonpath='{.data.phase}')
[[ "$decision:$phase" == NONE:PRE_CUTOVER ]] || {
  echo "Refusing source start from decision=$decision phase=$phase." >&2; exit 1;
}
bash "$LAB_DIR/wait-offsets.sh" source 0

echo 'Starting the bounded source producer and consumer teaching clients.'
k scale deployment/source-producer --replicas=1
k rollout status deployment/source-producer --timeout=180s
bash "$LAB_DIR/wait-app-log.sh" source-producer 'PRODUCER_WAITING kafka_producer_open=true'
bash "$LAB_DIR/wait-offsets.sh" source 2
k scale deployment/source-consumer --replicas=1
k rollout status deployment/source-consumer --timeout=180s
bash "$LAB_DIR/wait-app-log.sh" source-consumer 'CONSUMER_WAITING committed=2'
bash "$LAB_DIR/wait-group.sh" source 2 active
bash "$LAB_DIR/wait-mm2.sh" full
bash "$LAB_DIR/wait-offsets.sh" target 2
bash "$LAB_DIR/wait-group.sh" target 2 inactive
k patch configmap cutover-state --type=merge \
  -p '{"data":{"phase":"SOURCE_ACTIVE","decision":"NONE","target_activity":"NONE"}}' >/dev/null
echo 'PRE_CUTOVER_READY source_end=2 source_commit=2 target_end=2 target_commit=2 source_clients=active'
