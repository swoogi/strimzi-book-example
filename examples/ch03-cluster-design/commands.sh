#!/usr/bin/env bash
# Reference commands. Run the relevant blocks manually.
echo 'Reference only. Follow the chapter and run commands manually.' >&2
exit 1

# tag::ch03d-input-01[]
cd examples/ch03-cluster-design
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch03-design
# end::ch03d-input-01[]

# tag::ch03d-input-02[]
kubectl -n kafka apply \
  -f manifests/controllers.yaml -f manifests/brokers.yaml
kubectl -n kafka apply -f manifests/kafka.yaml
kubectl -n kafka wait \
  kafka/commerce-kafka --for=condition=Ready --timeout=600s
kubectl -n kafka get kafkanodepool
kubectl -n kafka get pods \
  -l strimzi.io/cluster=commerce-kafka -o wide
# end::ch03d-input-02[]

# tag::ch03d-input-03[]
kubectl -n kafka apply \
  -f manifests/topic.yaml -f manifests/client.yaml
kubectl -n kafka wait \
  kafkatopic/orders --for=condition=Ready --timeout=180s
kubectl -n kafka wait \
  pod/kafka-client --for=condition=Ready --timeout=180s
bash verify-messages.sh
bash inspect-replication.sh
# end::ch03d-input-03[]

# tag::ch03d-input-04[]
bash change-broker-state.sh stop-one
bash verify-messages.sh
# end::ch03d-input-04[]

# tag::ch03d-input-05[]
bash change-broker-state.sh stop-second
bash verify-rejected-write.sh
# end::ch03d-input-05[]

# tag::ch03d-input-06[]
bash change-broker-state.sh recover
bash verify-messages.sh
# end::ch03d-input-06[]

# tag::ch03d-input-07[]
kubectl get storageclass standard -o yaml
kubectl -n kafka get pvc
bash inspect-storage.sh
# end::ch03d-input-07[]

# tag::ch03d-input-08[]
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-log-dirs.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9092 \
  --describe --topic-list orders
bash inspect-capacity.sh
bash inspect-resources.sh
# end::ch03d-input-08[]

# tag::ch03d-input-09[]
bash record-deletion-baseline.sh
kubectl -n kafka delete \
  kafka/commerce-kafka --timeout=180s
kubectl -n kafka get kafkanodepool,pvc
# end::ch03d-input-09[]

# tag::ch03d-input-10[]
kubectl -n kafka delete \
  kafkanodepool brokers controllers --timeout=180s
kubectl -n kafka wait pod \
  -l strimzi.io/cluster=commerce-kafka \
  --for=delete --timeout=180s
bash inspect-retained-storage.sh
# end::ch03d-input-10[]

# tag::ch03d-input-11[]
bash cleanup.sh
unset KUBECONFIG
# end::ch03d-input-11[]
