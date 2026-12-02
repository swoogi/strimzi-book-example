#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

phase=${1:?Usage: bash record-state.sh PHASE OPERATOR KAFKA METADATA}
expected_operator=${2:?Usage: bash record-state.sh PHASE OPERATOR KAFKA METADATA}
expected_kafka=${3:?Usage: bash record-state.sh PHASE OPERATOR KAFKA METADATA}
expected_metadata=${4:?Usage: bash record-state.sh PHASE OPERATOR KAFKA METADATA}
[[ "$phase" =~ ^[a-z0-9-]+$ ]] || {
  echo "Invalid phase: $phase" >&2
  exit 2
}

bash wait-kafka.sh "$expected_operator" "$expected_kafka" "$expected_metadata"
mkdir -p .state

operator_image=$(k get deployment strimzi-cluster-operator \
  -o jsonpath='{.spec.template.spec.containers[0].image}')
operator_uid=$(k get pod -l name=strimzi-cluster-operator \
  -o jsonpath='{.items[0].metadata.uid}')
[[ "$operator_image" == "quay.io/strimzi/operator:$expected_operator" ]] || {
  echo "Operator image mismatch: expected quay.io/strimzi/operator:$expected_operator, got $operator_image" >&2
  exit 1
}

k get crd -o json | jq -r '
  [.items[] | select(.spec.group | endswith("strimzi.io")) |
   [.metadata.name, (.metadata.generation|tostring), .metadata.resourceVersion,
    (.status.storedVersions|join(","))] | @tsv] | sort[]' \
  > ".state/$phase-crds.tsv"
[[ -s ".state/$phase-crds.tsv" ]] || {
  echo "No Strimzi CRDs were recorded for phase $phase." >&2
  exit 1
}
awk -F'\t' '$4!="v1" {bad++} END {exit bad+0}' ".state/$phase-crds.tsv" || {
  echo "A Strimzi CRD has a stored version other than v1:" >&2
  cat ".state/$phase-crds.tsv" >&2
  exit 1
}

k get pod -l "strimzi.io/cluster=$KAFKA_CLUSTER,strimzi.io/pool-name=$NODE_POOL" \
  -o json | jq -r '[.items[] | select(.metadata.deletionTimestamp == null) |
    [.metadata.name, .metadata.uid, .spec.containers[0].image,
     ([.status.containerStatuses[].restartCount] | add | tostring),
     .spec.nodeName]] | sort_by(.[0])[] | @tsv' \
  > ".state/$phase-pods.tsv"
[[ $(wc -l < ".state/$phase-pods.tsv") -eq 3 ]] || {
  echo "Expected 3 Kafka Pods in phase $phase:" >&2
  cat ".state/$phase-pods.tsv" >&2
  exit 1
}
awk -F'\t' -v image="quay.io/strimzi/kafka:$expected_operator-kafka-$expected_kafka" \
  '$3!=image || $4!=0 {bad++} END {exit bad+0}' ".state/$phase-pods.tsv" || {
  echo "A Kafka Pod has an unexpected image or a restart; expected image quay.io/strimzi/kafka:$expected_operator-kafka-$expected_kafka:" >&2
  cat ".state/$phase-pods.tsv" >&2
  exit 1
}

k exec kafka-client -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$BOOTSTRAP" --describe --topic orders \
  > ".state/$phase-topic.txt"
partition_count=$(grep -c $'Partition: [0-9]' ".state/$phase-topic.txt")
[[ "$partition_count" -eq 3 ]] || {
  echo "Expected 3 partitions in orders, found $partition_count:" >&2
  cat ".state/$phase-topic.txt" >&2
  exit 1
}
awk '
  /Partition: [0-9]/ {
    split($0, fields, "Isr: ");
    split(fields[2], isr, "\t");
    count=split(isr[1], ids, ",");
    if (count != 3) bad++
  }
  END {exit bad+0}' ".state/$phase-topic.txt" || {
  echo "A partition of orders has fewer than 3 in-sync replicas:" >&2
  cat ".state/$phase-topic.txt" >&2
  exit 1
}

broker_pod=$(cut -f1 ".state/$phase-pods.tsv" | head -1)
k exec "$broker_pod" -c kafka -- /opt/kafka/bin/kafka-features.sh \
  --bootstrap-server "$BOOTSTRAP" describe \
  > ".state/$phase-features.txt"
grep -F "Feature: metadata.version" ".state/$phase-features.txt" | \
  grep -F "FinalizedVersionLevel: $expected_metadata" >/dev/null || {
  echo "metadata.version is not finalized at $expected_metadata:" >&2
  cat ".state/$phase-features.txt" >&2
  exit 1
}
k exec "$broker_pod" -c kafka -- sh -c \
  'basename "$(find /opt/kafka/libs -maxdepth 1 -name "kafka_*.jar" -print -quit)"' \
  > ".state/$phase-binary-version.txt"
grep -E "^kafka_[^-]+-$expected_kafka\\.jar$" ".state/$phase-binary-version.txt" >/dev/null || {
  echo "Kafka binary is not $expected_kafka:" >&2
  cat ".state/$phase-binary-version.txt" >&2
  exit 1
}

status=$(k get kafka "$KAFKA_CLUSTER" -o jsonpath='{.status.operatorLastSuccessfulVersion}{"|"}{.status.kafkaVersion}{"|"}{.status.kafkaMetadataVersion}')
printf '%s\t%s\n' "$operator_uid" "$operator_image" > ".state/$phase-operator.tsv"
printf 'phase=%s status=%s operator_image=%s crds_v1=%s kafka_pods=3 isr=3 metadata=%s\n' \
  "$phase" "$status" "$operator_image" "$(wc -l < ".state/$phase-crds.tsv" | tr -d ' ')" "$expected_metadata"
cat ".state/$phase-pods.tsv"
grep -F 'Feature: metadata.version' ".state/$phase-features.txt"
cat ".state/$phase-binary-version.txt"
