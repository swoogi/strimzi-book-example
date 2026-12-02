#!/usr/bin/env bash
echo 'This file is a command reference. Run one documented block at a time.' >&2
exit 1

# tag::ch12-input-01[]
cd examples/ch12-troubleshooting
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch12-troubleshooting
# end::ch12-input-01[]

# tag::ch12-input-02[]
kubectl -n kafka delete rolebinding strimzi-cluster-operator
kubectl -n kafka apply -f changes/kafka-retention-change.yaml
kubectl -n kafka wait kafka/commerce-kafka \
  --for=condition=NotReady --timeout=180s
# end::ch12-input-02[]

# tag::ch12-investigate-rbac[]
kubectl -n kafka get kafka commerce-kafka -o json | jq \
  '{generation:.metadata.generation,
    observedGeneration:.status.observedGeneration,
    conditions:.status.conditions}'
kubectl --context kind-strimzi-ch12-troubleshooting auth can-i \
  get serviceaccounts/commerce-kafka-cluster-operator \
  --as=system:serviceaccount:kafka:strimzi-cluster-operator -n kafka || true
kubectl -n kafka logs deployment/strimzi-cluster-operator --since=10m | \
  grep -F 'serviceaccounts "commerce-kafka-cluster-operator" is forbidden'
bash verify-rbac-failure.sh
bash verify-recovery.sh baseline rbac-during
# end::ch12-investigate-rbac[]

# tag::ch12-input-03[]
kubectl -n kafka apply -f changes/cluster-operator-rbac.yaml
kubectl -n kafka annotate kafka commerce-kafka \
  diagnostics.example.com/reconcile=rbac-recovery --overwrite
bash verify-rbac-recovery.sh
bash verify-recovery.sh rbac-during rbac-recovered
# end::ch12-input-03[]

# tag::ch12-input-04[]
before_uid=$(kubectl -n kafka get pod commerce-kafka-diagnostic-2 \
  -o jsonpath='{.metadata.uid}') && \
  test -n "$before_uid" && \
  kubectl -n kafka apply -f changes/node-pool-unschedulable.yaml && \
  bash wait-pending.sh "$before_uid"
# end::ch12-input-04[]

# tag::ch12-investigate-pending[]
kubectl -n kafka get pod commerce-kafka-diagnostic-2 -o json | jq \
  '{uid:.metadata.uid,phase:.status.phase,nodeName:.spec.nodeName,
    conditions:.status.conditions,containerStatuses:.status.containerStatuses}'
kubectl -n kafka describe pod commerce-kafka-diagnostic-2
kubectl get node strimzi-ch12-troubleshooting-control-plane --show-labels
bash verify-pending.sh
bash verify-recovery.sh rbac-recovered pending
# end::ch12-investigate-pending[]

# tag::ch12-input-05[]
kubectl label node strimzi-ch12-troubleshooting-control-plane \
  diagnostics.example.com/kafka=enabled
bash verify-pending-recovery.sh
bash verify-recovery.sh pending placement-recovered
# end::ch12-input-05[]

# tag::ch12-input-oom[]
kubectl -n kafka patch kafkanodepool diagnostic --type=merge -p \
  '{"spec":{"resources":{"requests":{"memory":"200Mi"},
    "limits":{"memory":"300Mi"}}}}'
bash wait-oom-restarts.sh
# end::ch12-input-oom[]

# tag::ch12-investigate-oom[]
kubectl -n kafka get pod commerce-kafka-diagnostic-2 -o json | jq \
  '. as $pod | .status.containerStatuses[] |
   select(.name=="kafka") |
   {pod_uid:$pod.metadata.uid,restartCount,state,lastState}'
kubectl -n kafka logs commerce-kafka-diagnostic-2 -c kafka \
  --previous --tail=3
# end::ch12-investigate-oom[]

# tag::ch12-verify-oom[]
bash verify-oom.sh
kubectl -n kafka wait kafka/commerce-kafka \
  --for=condition=NotReady --timeout=600s
kubectl -n kafka get kafka commerce-kafka -o json | jq \
  '[.status.conditions[] | {type,status,reason}]'
# end::ch12-verify-oom[]

# tag::ch12-input-oom-recovery[]
kubectl -n kafka patch kafkanodepool diagnostic --type=merge -p \
  '{"spec":{"resources":{"requests":{"memory":"384Mi"},
    "limits":{"memory":"640Mi"}}}}'
bash verify-oom-recovery.sh
bash verify-recovery.sh placement-recovered oom-recovered
# end::ch12-input-oom-recovery[]

# tag::ch12-input-06[]
kubectl -n kafka apply -f changes/topic-message-limit.yaml
bash verify-topic-config.sh 256
# end::ch12-input-06[]

# tag::ch12-investigate-message-limit[]
kubectl -n kafka get kafkatopic priority-orders -o json | jq \
  '{generation:.metadata.generation,
    observedGeneration:.status.observedGeneration,
    conditions:.status.conditions}'
kubectl -n kafka exec kafka-client -- /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9092 \
  --entity-type topics --entity-name priority-orders --describe
kubectl -n kafka get endpointslice \
  -l kubernetes.io/service-name=commerce-kafka-kafka-bootstrap
# end::ch12-investigate-message-limit[]

# tag::ch12-input-07[]
rejected_exit=0
bash send-large-order.sh diagnostic-priority-000001 rejected || rejected_exit=$?
echo "rejected_exit=$rejected_exit"
test "$rejected_exit" -eq 1 && \
  before=$(awk -F= '$1=="before_offset" {print $2}' \
    .state/large-rejected/result.txt) && \
  bash verify-large-message.sh diagnostic-priority-000001 "$before" 0 && \
  bash verify-recovery.sh oom-recovered message-limit-active
# end::ch12-input-07[]

# tag::ch12-input-08[]
kubectl -n kafka apply -f manifests/priority-topic.yaml
bash verify-topic-config.sh 4096
bash send-large-order.sh diagnostic-priority-000001 recovered
before=$(awk -F= '$1=="before_offset" {print $2}' \
  .state/large-recovered/result.txt)
bash verify-large-message.sh diagnostic-priority-000001 "$before" 1
bash verify-recovery.sh message-limit-active message-limit-recovered
# end::ch12-input-08[]

# tag::ch12-input-09[]
bash cleanup.sh
unset KUBECONFIG
# end::ch12-input-09[]
