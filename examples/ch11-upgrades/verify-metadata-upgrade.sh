#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
bash record-state.sh metadata-final 1.3.1 4.3.1 4.3-IV0

cut -f1-3 .state/kafka-4-3-pods.tsv > .state/kafka-4-3-pods.compare
cut -f1-3 .state/metadata-final-pods.tsv > .state/metadata-final-pods.compare
cmp .state/kafka-4-3-pods.compare .state/metadata-final-pods.compare || {
  echo "Kafka Pods changed during the metadata version upgrade." >&2
  exit 1
}
printf 'metadata_upgrade=4.2-IV1-to-4.3-IV0 kafka_pod_uids_unchanged=true\n'
bash verify-traffic.sh metadata-final kafka-4-3
