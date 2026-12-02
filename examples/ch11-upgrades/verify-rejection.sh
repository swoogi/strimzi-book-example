#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

phase=${1:?Usage: bash verify-rejection.sh PHASE PREVIOUS_PHASE MESSAGE_PATTERN}
previous=${2:?Usage: bash verify-rejection.sh PHASE PREVIOUS_PHASE MESSAGE_PATTERN}
pattern=${3:?Usage: bash verify-rejection.sh PHASE PREVIOUS_PHASE MESSAGE_PATTERN}
deadline=$((SECONDS + 180))

while (( SECONDS < deadline )); do
  snapshot=$(k get kafka "$KAFKA_CLUSTER" -o json | jq -r '
    ([.status.conditions[]? | select(.type=="NotReady")] | first // {}) as $c |
    [.metadata.generation, .status.observedGeneration,
     ($c.status // ""), ($c.reason // ""), ($c.message // "")] | @tsv')
  generation=$(cut -f1 <<<"$snapshot")
  observed_generation=$(cut -f2 <<<"$snapshot")
  condition=$(cut -f3- <<<"$snapshot")
  [[ "$generation" == "$observed_generation" && "$condition" == *"$pattern"* ]] && break
  sleep 3
done
[[ "$generation" == "$observed_generation" && "$condition" == *"$pattern"* ]] || {
  echo "Expected rejection pattern was not observed: $pattern" >&2
  k get kafka "$KAFKA_CLUSTER" -o yaml >&2
  exit 1
}

k get pod -l "strimzi.io/cluster=$KAFKA_CLUSTER,strimzi.io/pool-name=$NODE_POOL" \
  -o json | jq -r '[.items[] | select(.metadata.deletionTimestamp == null) |
    [.metadata.name, .metadata.uid, .spec.containers[0].image,
     ([.status.containerStatuses[].restartCount] | add | tostring),
     .spec.nodeName]] | sort_by(.[0])[] | @tsv' > ".state/$phase-pods.tsv"
cut -f1-3 ".state/$previous-pods.tsv" > ".state/$previous-pods.compare"
cut -f1-3 ".state/$phase-pods.tsv" > ".state/$phase-pods.compare"
cmp ".state/$previous-pods.compare" ".state/$phase-pods.compare"

printf 'phase=%s generation=%s observedGeneration=%s rejected=%s\n' \
  "$phase" "$generation" "$observed_generation" "$condition"
bash verify-traffic.sh "$phase" "$previous"
