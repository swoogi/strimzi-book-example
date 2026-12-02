#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

previous=${1:?Usage: bash observe-roll.sh PREVIOUS_PHASE EXPECTED_IMAGE}
expected_image=${2:?Usage: bash observe-roll.sh PREVIOUS_PHASE EXPECTED_IMAGE}
[[ -f ".state/$previous-pods.tsv" ]]
old_uids=$(cut -f2 ".state/$previous-pods.tsv" | sort)
deadline=$((SECONDS + 900))
last_signature=
observations=0
minimum_ready=3

while (( SECONDS < deadline )); do
  pods=$(k get pod -l "strimzi.io/cluster=$KAFKA_CLUSTER,strimzi.io/pool-name=$NODE_POOL" \
    -o json | jq -r '[.items[] | select(.metadata.deletionTimestamp == null) |
      [.metadata.name, .metadata.uid, .spec.containers[0].image,
       ([.status.conditions[]? | select(.type=="Ready") | .status] | first // "False")]] |
      sort_by(.[0])[] | @tsv')
  live=$(printf '%s\n' "$pods" | grep -c .)
  ready=$(awk -F'\t' '$4=="True" {count++} END {print count+0}' <<<"$pods")
  changed=$(comm -13 <(printf '%s\n' "$old_uids") <(printf '%s\n' "$pods" | cut -f2 | sort) | wc -l | tr -d ' ')
  (( ready < minimum_ready )) && minimum_ready=$ready
  signature="$live|$ready|$changed|$(printf '%s\n' "$pods" | cut -f1-4 | tr '\n' ';')"
  if [[ "$signature" != "$last_signature" ]]; then
    printf 'time=%s live=%s ready=%s new_uids=%s pods=%s\n' \
      "$(date -u +%H:%M:%S)" "$live" "$ready" "$changed" \
      "$(printf '%s\n' "$pods" | awk -F'\t' '{printf "%s:%s:%s ",$1,$4,$3}')"
    last_signature=$signature
    observations=$((observations + 1))
  fi
  if [[ "$live" -eq 3 && "$ready" -eq 3 && "$changed" -eq 3 ]]; then
    wrong_images=$(awk -F'\t' -v expected="$expected_image" '$3!=expected {bad++} END {print bad+0}' <<<"$pods")
    [[ "$wrong_images" -eq 0 ]] && {
      printf 'rolling_complete=true observations=%s minimum_ready=%s\n' "$observations" "$minimum_ready"
      exit 0
    }
  fi
  sleep 2
done

echo "Timed out observing rolling update from phase $previous." >&2
printf '%s\n' "$pods" >&2
exit 1
