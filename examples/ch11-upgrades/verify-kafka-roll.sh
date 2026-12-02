#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
phase=${1:?Usage: bash verify-kafka-roll.sh PHASE PREVIOUS_PHASE KAFKA METADATA}
previous=${2:?Usage: bash verify-kafka-roll.sh PHASE PREVIOUS_PHASE KAFKA METADATA}
expected_kafka=${3:?Usage: bash verify-kafka-roll.sh PHASE PREVIOUS_PHASE KAFKA METADATA}
expected_metadata=${4:?Usage: bash verify-kafka-roll.sh PHASE PREVIOUS_PHASE KAFKA METADATA}

bash record-state.sh "$phase" 1.3.1 "$expected_kafka" "$expected_metadata"
old_uids=$(cut -f2 ".state/$previous-pods.tsv" | sort)
new_uids=$(cut -f2 ".state/$phase-pods.tsv" | sort)
overlap=$(comm -12 <(printf '%s\n' "$old_uids") <(printf '%s\n' "$new_uids") | wc -l | tr -d ' ')
[[ "$overlap" -eq 0 ]] || {
  echo "Not all Kafka Pods were replaced; $overlap Pod UIDs are unchanged since $previous." >&2
  exit 1
}
printf 'rolling_update=%s all_three_pod_uids_changed=true kafka=%s metadata=%s\n' \
  "$phase" "$expected_kafka" "$expected_metadata"
bash verify-traffic.sh "$phase" "$previous"
