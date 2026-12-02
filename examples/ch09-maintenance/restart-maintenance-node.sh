#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab
command -v docker >/dev/null
[[ -f .state/maintenance-target.tsv ]]
IFS=$'\t' read -r pod_name pvc_name pv_name node_name before_started < .state/maintenance-target.tsv
cordoned=$(kubectl --context "$CONTEXT" get node "$node_name" -o jsonpath='{.spec.unschedulable}')
[[ "$cordoned" == true ]]
docker restart "$node_name"
after_started=$(docker inspect -f '{{.State.StartedAt}}' "$node_name")
[[ "$after_started" != "$before_started" ]]
kubectl --context "$CONTEXT" wait node "$node_name" --for=condition=Ready --timeout=180s >/dev/null
ks rollout status daemonset/ch09-rawfile-rawfile-localpv-node --timeout=180s >/dev/null
snapshot=$(k get pod "$pod_name" -o json | jq -r '[.status.phase,(.spec.nodeName // "none")] | @tsv')
[[ "$snapshot" == $'Pending\tnone' ]]
printf 'node=%s before_started=%s after_started=%s kafka_pod=Pending\n' \
  "$node_name" "$before_started" "$after_started"
