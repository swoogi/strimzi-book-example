#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

label=${1:?Usage: bash snapshot-change.sh LABEL}
[[ "$label" =~ ^[a-z0-9-]+$ ]] || exit 2
install -d -m 0700 .state
generation=$(k get kafka "$KAFKA_CLUSTER" -o jsonpath='{.metadata.generation}')
bash wait-kafka.sh "$generation" >/dev/null
observed=$(k get kafka "$KAFKA_CLUSTER" -o jsonpath='{.status.observedGeneration}')
k get pods -l "strimzi.io/cluster=$KAFKA_CLUSTER,strimzi.io/pool-name=$NODE_POOL" \
  -o json | jq -r '.items | sort_by(.metadata.name)[] | [.metadata.name,.metadata.uid] | @tsv' \
  > ".state/$label-pods.tsv"
printf '%s\t%s\n' "$generation" "$observed" > ".state/$label-generation.tsv"
printf 'generation=%s observedGeneration=%s\n' "$generation" "$observed"
cat ".state/$label-pods.tsv"
