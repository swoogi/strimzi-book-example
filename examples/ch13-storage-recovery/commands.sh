#!/usr/bin/env bash
echo 'Reference only: run the chapter 13 commands one block at a time.' >&2
exit 1

# tag::ch13-input-01[]
cd examples/ch13-storage-recovery
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch13-storage-recovery
# end::ch13-input-01[]

# tag::ch13-input-02[]
bash baseline.sh
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9092 \
  --describe --group fulfillment
# end::ch13-input-02[]

# tag::ch13-input-03[]
bash fill-broker-volumes.sh
bash trigger-disk-write.sh
bash wait-enospc.sh
# end::ch13-input-03[]

# tag::ch13-investigate-enospc[]
kubectl -n kafka get pod commerce-kafka-brokers-3 \
  commerce-kafka-brokers-4
{
  kubectl -n kafka logs commerce-kafka-brokers-3 \
    -c kafka --previous --tail=200 2>/dev/null || true
  kubectl -n kafka logs commerce-kafka-brokers-3 \
    -c kafka --tail=200 2>/dev/null || true
} | grep -E 'No space left on device|unsafe memory access operation'
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9092 \
  --describe --topic orders
bash verify-state.sh 6 3 1 data/orders-before.jsonl
# end::ch13-investigate-enospc[]

# tag::ch13-input-04[]
bash verify-failed-write.sh
# end::ch13-input-04[]

# tag::ch13-input-05[]
bash reclaim-space.sh
bash resume-after-enospc.sh
# end::ch13-input-05[]

# tag::ch13-input-06[]
bash record-replacement-target.sh
kubectl -n kafka annotate pod commerce-kafka-brokers-3 \
  strimzi.io/delete-pod-and-pvc=true --overwrite
bash wait-replacement-pending.sh
# end::ch13-input-06[]

# tag::ch13-investigate-replacement[]
pv_columns='NAME:.metadata.name,'
pv_columns+='RECLAIM:.spec.persistentVolumeReclaimPolicy,'
pv_columns+='PHASE:.status.phase'
kubectl get pv ch13-broker-3 -o "custom-columns=$pv_columns"

pvc_columns='NAME:.metadata.name,UID:.metadata.uid,'
pvc_columns+='PHASE:.status.phase,VOLUME:.spec.volumeName'
kubectl -n kafka get pvc data-0-commerce-kafka-brokers-3 \
  -o "custom-columns=$pvc_columns"
# end::ch13-investigate-replacement[]

# tag::ch13-input-07[]
bash discard-unavailable-volume.sh
kubectl apply -f manifests/replacement-pv.yaml
bash wait-volume-replacement.sh
# end::ch13-input-07[]

# tag::ch13-input-08[]
bash finalize-replacement.sh
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9092 \
  --describe --group fulfillment
# end::ch13-input-08[]

# tag::ch13-input-09[]
bash cleanup.sh
unset KUBECONFIG
# end::ch13-input-09[]
