#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

attempt=${1:-}
case "$attempt" in
  first) expected_phase=REPLICATION_PAUSED; commit=2; end=3; boundary=boundary-a ;;
  final) expected_phase=RETURNED; commit=4; end=5; boundary=boundary-b ;;
  *) echo 'Usage: bash stop-source.sh first|final' >&2; exit 1 ;;
esac
phase=$(k get configmap cutover-state -o jsonpath='{.data.phase}')
[[ "$phase" == "$expected_phase" ]] || { echo "Expected phase $expected_phase, observed $phase." >&2; exit 1; }

echo "Stopping the teaching consumer first and confirming committed next offset $commit."
consumer_pod=$(k get pod -l app=source-consumer -o jsonpath='{.items[0].metadata.name}')
k logs "$consumer_pod" --tail=200
k scale deployment/source-consumer --replicas=0
k wait --for=delete pod/"$consumer_pod" --timeout=90s
bash "$LAB_DIR/wait-group.sh" source "$commit" inactive

echo "Requesting and acknowledging $boundary before stopping the teaching producer."
producer_pod=$(k get pod -l app=source-producer -o jsonpath='{.items[0].metadata.name}')
k exec "$producer_pod" -- touch /control/approve-stop
k exec "$producer_pod" -- test -f /control/approve-stop
bash "$LAB_DIR/wait-app-log.sh" source-producer 'STOP_BATCH_READY_TO_TERMINATE'
stop_log=$(k logs "$producer_pod" --tail=200)
printf '%s\n' "$stop_log"
grep -F 'BATCH_ACKNOWLEDGED label=stop' <<< "$stop_log" >/dev/null || {
  echo 'Producer termination did not preserve the final batch acknowledgement.' >&2; exit 1;
}
if grep -F 'STOP_BATCH_FAILED' <<< "$stop_log" >/dev/null; then
  echo 'Producer logged a stop batch failure.' >&2
  exit 1
fi
bash "$LAB_DIR/wait-offsets.sh" source "$end"
k scale deployment/source-producer --replicas=0
k wait --for=delete pod/"$producer_pod" --timeout=90s
[[ $(k get deployment source-producer -o jsonpath='{.spec.replicas}') == 0 ]] || {
  echo 'Teaching producer Deployment is not stopped.' >&2; exit 1;
}

next_phase=FIRST_SOURCE_STOPPED
[[ "$attempt" == final ]] && next_phase=FINAL_SOURCE_STOPPED
k patch configmap cutover-state --type=merge -p "{\"data\":{\"phase\":\"$next_phase\"}}" >/dev/null
echo "SOURCE_BOUNDARY_CONFIRMED attempt=$attempt source_end=$end source_commit=$commit clients=stopped"
