#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

label=${1:-before-pause}
[[ -f ".state/$label-pods.tsv" ]]
generation=$(k get kafka "$KAFKA_CLUSTER" -o jsonpath='{.metadata.generation}')
bash wait-kafka.sh "$generation"
for broker_id in 0 1 2; do
  config_output=$(k exec kafka-client -- /opt/kafka/bin/kafka-configs.sh \
    --bootstrap-server "$SCRAM_BOOTSTRAP" \
    --command-config /tmp/security/observer.properties \
    --entity-type brokers --entity-name "$broker_id" --describe --all)
  printf '%s\n' "$config_output" | \
    grep -E '(^|[[:space:],])log\.retention\.check\.interval\.ms=240000([[:space:],]|$)' >/dev/null || {
      echo "The resumed configuration is not active on broker $broker_id." >&2
      printf '%s\n' "$config_output" >&2
      exit 1
    }
done
k get pods -l "strimzi.io/cluster=$KAFKA_CLUSTER,strimzi.io/pool-name=$NODE_POOL" \
  -o json | jq -r '.items | sort_by(.metadata.name)[] | [.metadata.name,.metadata.uid] | @tsv' \
  > .state/resumed-pods.tsv
[[ $(wc -l < ".state/$label-pods.tsv") -eq 3 && $(wc -l < .state/resumed-pods.tsv) -eq 3 ]]
cmp -s <(cut -f1 ".state/$label-pods.tsv") <(cut -f1 .state/resumed-pods.tsv) || {
  echo 'The expected three Kafka Pod names changed across reconciliation.' >&2
  exit 1
}
changed=$(join -t $'\t' -j 1 ".state/$label-pods.tsv" .state/resumed-pods.tsv | awk -F'\t' '$2 != $3 {count++} END {print count+0}')
[[ "$changed" -eq 3 ]] || {
  echo "The read-only broker configuration required all three Kafka Pods to roll; changed=$changed" >&2
  exit 1
}
printf 'resumed generation=%s changed_pod_uids=%s active_config=log.retention.check.interval.ms=240000\n' \
  "$generation" "$changed"
bash topic-state.sh 3 >/dev/null
bash verify-roundtrip.sh pause-resume-001 resumed
