#!/usr/bin/env bash
set -Eeuo pipefail

echo 'Reference only: run the chapter 9 commands one block at a time from README.md.' >&2
exit 1

# Setup
# tag::ch09m-input-01[]
cd examples/ch09-maintenance
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch09-maintenance
# end::ch09m-input-01[]

# Pause, store a declaration, and resume reconciliation
# tag::ch09m-input-02[]
bash snapshot-change.sh before-pause
kubectl -n kafka annotate kafka commerce-kafka \
  strimzi.io/pause-reconciliation=true
kubectl -n kafka apply -f changes/kafka-retention-scan.yaml
bash verify-paused.sh before-pause
# end::ch09m-input-02[]
# tag::ch09m-input-03[]
kubectl annotate kafka commerce-kafka \
  strimzi.io/pause-reconciliation- -n kafka
bash verify-resumed.sh before-pause
# end::ch09m-input-03[]

# Renew the cluster CA certificate with the existing key
# tag::ch09m-input-04[]
bash record-ca.sh before-renew
kubectl -n kafka annotate secret commerce-kafka-cluster-ca-cert \
  strimzi.io/force-renew=true --overwrite
bash verify-ca.sh renew before-renew
bash verify-roundtrip.sh ca-renew-001 ca-renew
# end::ch09m-input-04[]

# Replace the cluster CA key and distribute new trust
# tag::ch09m-input-05[]
bash record-ca.sh before-replace
kubectl -n kafka annotate secret commerce-kafka-cluster-ca \
  strimzi.io/force-replace=true --overwrite
bash verify-ca.sh replace before-replace
bash refresh-trust.sh
bash verify-roundtrip.sh ca-replace-001 ca-replace
# end::ch09m-input-05[]

# Expand PVC requests and mounted filesystems
# tag::ch09m-input-06[]
bash storage-snapshot.sh before-expand
kubectl -n kafka apply -f changes/node-pool-expanded.yaml
bash wait-storage-expanded.sh before-expand
bash storage-snapshot.sh after-expand
# end::ch09m-input-06[]

# Drain one broker node, observe the budget, restart the node, and recover
# tag::ch09m-input-07[]
bash drain-node.sh 2
bash verify-second-eviction.sh 1
# end::ch09m-input-07[]
# tag::ch09m-input-08[]
bash restart-maintenance-node.sh
bash recover-maintenance-node.sh
# end::ch09m-input-08[]

# Cleanup
# tag::ch09m-input-09[]
bash cleanup.sh
unset KUBECONFIG
# end::ch09m-input-09[]
