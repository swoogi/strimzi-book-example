#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

pvc=data-0-commerce-kafka-brokers-3
old_pv=ch13-broker-3
old_uid_file=.state/broker-3-pvc-before.uid
[[ -s "$old_uid_file" ]]
old_uid=$(<"$old_uid_file")

echo 'Waiting up to 180s for the old PV to be Released and the recreated PVC to be Pending.'
deadline=$((SECONDS + 180))
while (( SECONDS < deadline )); do
  pv_phase=$(kubectl --context "$CONTEXT" get pv "$old_pv" \
    -o jsonpath='{.status.phase}' 2>/dev/null || true)
  pvc_uid=$(k get pvc "$pvc" -o jsonpath='{.metadata.uid}' 2>/dev/null || true)
  pvc_phase=$(k get pvc "$pvc" -o jsonpath='{.status.phase}' 2>/dev/null || true)
  if [[ "$pv_phase" == Released && -n "$pvc_uid" && \
    "$pvc_uid" != "$old_uid" && "$pvc_phase" == Pending ]]; then
    break
  fi
  sleep 2
done
[[ "$pv_phase" == Released && -n "$pvc_uid" && \
  "$pvc_uid" != "$old_uid" && "$pvc_phase" == Pending ]] || {
  echo "Replacement gate not reached: old_pv=$pv_phase new_pvc=${pvc_phase:-missing}." >&2
  exit 1
}
printf 'old_pv=%s phase=%s old_pvc_uid=%s new_pvc_uid=%s new_pvc_phase=%s\n' \
  "$old_pv" "$pv_phase" "$old_uid" "$pvc_uid" "$pvc_phase"
