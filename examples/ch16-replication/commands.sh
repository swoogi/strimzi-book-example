#!/usr/bin/env bash
echo 'This file is a reading guide. Run one tagged block at a time.' >&2
exit 1

# tag::ch16-command-prepare[]
cd examples/ch16-replication
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch16
# end::ch16-command-prepare[]

# tag::ch16-command-source[]
bash verify-source-security.sh
bash produce.sh initial
bash consume.sh source initial
# end::ch16-command-source[]

# tag::ch16-command-permission-failure[]
kubectl -n kafka apply \
  -f changes/mm2-target-wrong-offset-sync-acl.yaml
bash wait-kafka-user.sh mm2-target
kubectl -n kafka apply -f manifests/mirror.yaml
bash verify-mm2-permission-failure.sh
# end::ch16-command-permission-failure[]

# tag::ch16-command-permission-recovery[]
kubectl -n kafka apply -f manifests/target-users.yaml
bash wait-kafka-user.sh mm2-target
kubectl -n kafka delete pod \
  -l strimzi.io/name=orders-mirror-mirrormaker2
bash wait-mm2.sh
bash produce.sh resume
bash wait-offsets.sh target 3
bash wait-group.sh target 2 inactive
# end::ch16-command-permission-recovery[]

# tag::ch16-command-active-group[]
kubectl -n kafka apply -f manifests/active-target-consumer.yaml
bash wait-group.sh target 2 active
bash consume.sh source resume
bash check-group.sh target 2 active
bash wait-checkpoint.sh 3
bash check-group.sh target 2 active
kubectl -n kafka logs active-target-consumer
kubectl -n kafka delete pod active-target-consumer
bash wait-group.sh target 3 inactive
# end::ch16-command-active-group[]

# tag::ch16-command-config[]
bash change-retention.sh 172800000
bash wait-retention.sh 172800000
# end::ch16-command-config[]

# tag::ch16-command-restart[]
kubectl -n kafka patch kafkamirrormaker2 orders-mirror \
  --type=merge -p '{"spec":{"replicas":0}}'
bash wait-mm2-scaled.sh 0
bash produce.sh final
bash wait-offsets.sh source 4
bash wait-offsets.sh target 3
kubectl -n kafka patch kafkamirrormaker2 orders-mirror \
  --type=merge -p '{"spec":{"replicas":1}}'
bash wait-mm2.sh
bash wait-offsets.sh target 4
bash consume.sh target final
bash verify-records.sh
bash verify-internal-topics.sh
# end::ch16-command-restart[]

# tag::ch16-command-cleanup[]
bash cleanup.sh
unset KUBECONFIG
# end::ch16-command-cleanup[]
