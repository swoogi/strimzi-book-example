#!/usr/bin/env bash
set -Eeuo pipefail

echo 'Reference only: run the chapter 11 commands one block at a time from README.md.' >&2
exit 1

# Prepare the independent starting state
# tag::ch11u-input-01[]
cd examples/ch11-upgrades
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch11-upgrades
# end::ch11u-input-01[]

# Inspect the support and API gates
# tag::ch11u-input-02[]
kubectl -n kafka get kafka commerce-kafka -o json | jq -r \
  '[.apiVersion, .status.operatorLastSuccessfulVersion,
    .status.kafkaVersion, .status.kafkaMetadataVersion] | @tsv'
kubectl get crd -o json | jq -r \
  '.items[] | select(.spec.group | endswith("strimzi.io")) |
   [.metadata.name, (.status.storedVersions|join(","))] | @tsv'
# end::ch11u-input-02[]

# Observe a safe compatibility rejection and recover the declaration
# tag::ch11u-input-03[]
kubectl -n kafka apply -f changes/kafka-too-early.yaml
bash verify-rejection.sh too-early baseline \
  UnsupportedKafkaVersionException
kubectl -n kafka apply -f manifests/kafka.yaml
bash record-state.sh recovered-1-1 1.1.0 4.2.0 4.2-IV1
bash verify-traffic.sh recovered-1-1 too-early
# end::ch11u-input-03[]

# Replace CRDs, RBAC, and the Cluster Operator with Strimzi 1.3.1
# tag::ch11u-input-04[]
kubectl -n kafka replace -f ../common/strimzi-1.3.1/operator.yaml
bash verify-operator-upgrade.sh
# end::ch11u-input-04[]

# Roll Kafka binaries while retaining the old metadata level
# tag::ch11u-input-05[]
kubectl -n kafka apply -f changes/kafka-4.3.1-binaries.yaml
bash observe-roll.sh operator-1-3 \
  quay.io/strimzi/kafka:1.3.1-kafka-4.3.1
bash verify-kafka-roll.sh kafka-4-3 operator-1-3 4.3.1 4.2-IV1
# end::ch11u-input-05[]

# Finalize the metadata version after the binary and service checks
# tag::ch11u-input-06[]
kubectl -n kafka apply -f changes/kafka-4.3.1-metadata.yaml
bash verify-metadata-upgrade.sh
# end::ch11u-input-06[]

# Remove only this chapter's cluster and connection file
# tag::ch11u-input-07[]
bash cleanup.sh
unset KUBECONFIG
# end::ch11u-input-07[]
