#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

label=${1:-before-pause}
[[ -f ".state/$label-generation.tsv" && -f ".state/$label-pods.tsv" ]]
IFS=$'\t' read -r before_generation before_observed < ".state/$label-generation.tsv"
deadline=$((SECONDS + 120))
while (( SECONDS < deadline )); do
  snapshot=$(k get kafka "$KAFKA_CLUSTER" -o json | jq -r '
    [.metadata.generation, .status.observedGeneration,
     .metadata.annotations["strimzi.io/pause-reconciliation"],
     ([.status.conditions[]? | select(.type=="ReconciliationPaused" and .status=="True")] | length)] | @tsv')
  IFS=$'\t' read -r generation observed paused pause_conditions <<<"$snapshot"
  if [[ "$generation" -eq $((before_generation + 1)) && "$observed" == "$before_observed" && "$paused" == true && "$pause_conditions" -eq 1 ]]; then
    break
  fi
  sleep 2
done
[[ "$generation" -eq $((before_generation + 1)) && "$observed" == "$before_observed" && "$paused" == true && "$pause_conditions" -eq 1 ]] || {
  echo "Pause state did not converge: $snapshot" >&2
  exit 1
}
k get pods -l "strimzi.io/cluster=$KAFKA_CLUSTER,strimzi.io/pool-name=$NODE_POOL" \
  -o json | jq -r '.items | sort_by(.metadata.name)[] | [.metadata.name,.metadata.uid] | @tsv' \
  > .state/paused-pods.tsv
cmp -s ".state/$label-pods.tsv" .state/paused-pods.tsv || {
  echo 'Kafka Pod UIDs changed while reconciliation was paused.' >&2
  diff -u ".state/$label-pods.tsv" .state/paused-pods.tsv >&2 || true
  exit 1
}
printf 'paused generation=%s observedGeneration=%s pod_uids=unchanged\n' "$generation" "$observed"
