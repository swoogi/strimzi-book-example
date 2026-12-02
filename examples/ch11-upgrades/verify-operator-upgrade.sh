#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

bash record-state.sh operator-1-3 1.3.1 4.2.0 4.2-IV1

old_operator_uid=$(cut -f1 .state/recovered-1-1-operator.tsv)
new_operator_uid=$(cut -f1 .state/operator-1-3-operator.tsv)
[[ "$old_operator_uid" != "$new_operator_uid" ]] || {
  echo "The Operator Pod UID did not change: $new_operator_uid" >&2
  exit 1
}

changed_crds=$(join -t $'\t' -j 1 .state/recovered-1-1-crds.tsv .state/operator-1-3-crds.tsv \
  | awk -F'\t' '$2!=$5 || $3!=$6 {changed++} END {print changed+0}')
[[ "$changed_crds" -gt 0 ]] || {
  echo "No CRD generation or resourceVersion changed after the replace." >&2
  exit 1
}

old_uids=$(cut -f2 .state/recovered-1-1-pods.tsv | sort)
new_uids=$(cut -f2 .state/operator-1-3-pods.tsv | sort)
overlap=$(comm -12 <(printf '%s\n' "$old_uids") <(printf '%s\n' "$new_uids") | wc -l | tr -d ' ')
[[ "$overlap" -eq 0 ]] || {
  echo "Kafka Pod UIDs overlap before and after the Operator upgrade: $overlap" >&2
  exit 1
}

printf 'operator_uid_changed=true crds_changed=%s kafka_pod_uids_changed=true kafka_version=4.2.0 metadata=4.2-IV1\n' \
  "$changed_crds"
bash verify-traffic.sh operator-1-3 recovered-1-1
