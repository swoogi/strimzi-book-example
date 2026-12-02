#!/usr/bin/env bash
# Command reference for Chapter 2. Run the tagged blocks from the book, not this file.
echo 'This file is a command reference. Run the tagged blocks from the chapter in order.' >&2
return 1 2>/dev/null || exit 1

# tag::ch02m-input-01[]
cd examples/ch02-operator-model
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch02-model
# end::ch02m-input-01[]

# tag::ch02m-input-02[]
kubectl get crd \
  kafkas.kafka.strimzi.io kafkanodepools.kafka.strimzi.io \
  kafkatopics.kafka.strimzi.io kafkausers.kafka.strimzi.io \
  -o \
  'custom-columns=NAME:.metadata.name,SCOPE:.spec.scope,KIND:.spec.names.kind'
kubectl -n kafka get kafka,kafkanodepool,kafkatopic,kafkauser
# end::ch02m-input-02[]

# tag::ch02m-input-03[]
kubectl -n strimzi-system get deployment strimzi-cluster-operator
kubectl -n kafka get deployment model-kafka-entity-operator \
  -o jsonpath='{.spec.template.spec.containers[*].name}{"\n"}'
kubectl -n kafka get kafka model-kafka \
  -o jsonpath='{.spec.entityOperator}{"\n"}'
# end::ch02m-input-03[]

# tag::ch02m-input-08[]
bash inspect-topic.sh
kubectl -n kafka apply -f manifests/topic-updated.yaml
bash wait-topic.sh ready
bash inspect-topic.sh
# end::ch02m-input-08[]

# tag::ch02m-input-05[]
bash inspect-scope.sh
# end::ch02m-input-05[]

# tag::ch02m-input-06[]
kubectl -n outside apply -f manifests/topic-outside-orders.yaml
sleep 15
bash inspect-outside-topic.sh
# end::ch02m-input-06[]

# tag::ch02m-input-07[]
kubectl -n outside delete -f manifests/topic-outside-orders.yaml
kubectl -n kafka apply -f manifests/topic-outside-orders.yaml
kubectl -n kafka wait kafkatopic/outside-orders \
  --for=condition=Ready --timeout=180s
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server model-kafka-kafka-bootstrap:9092 \
  --describe --topic outside-orders
# end::ch02m-input-07[]

# tag::ch02m-input-09[]
kubectl -n kafka apply -f manifests/topic-decrease.yaml
bash wait-topic.sh not-ready
kubectl -n kafka describe kafkatopic orders
# end::ch02m-input-09[]

# tag::ch02m-input-10[]
bash inspect-topic.sh
kubectl -n kafka logs deployment/model-kafka-entity-operator \
  -c topic-operator --since=10m --tail=100
kubectl -n kafka get events \
  --field-selector involvedObject.name=orders \
  --sort-by=.metadata.creationTimestamp
# end::ch02m-input-10[]

# tag::ch02m-input-11[]
kubectl -n kafka apply -f manifests/topic-updated.yaml
bash wait-topic.sh ready
bash inspect-topic.sh
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server model-kafka-kafka-bootstrap:9092 \
  --topic orders --from-beginning --max-messages 3 --timeout-ms 30000
# end::ch02m-input-11[]

# tag::ch02m-input-04[]
kubectl -n kafka get pods,services,configmaps,strimzipodsets \
  -l strimzi.io/cluster=model-kafka
bash inspect-owners.sh
# end::ch02m-input-04[]

# tag::ch02m-input-12[]
kubectl -n kafka get kafka,kafkanodepool,kafkatopic,pods,pvc
kubectl -n kafka describe kafka model-kafka
kubectl -n strimzi-system logs \
  deployment/strimzi-cluster-operator --tail=100
# end::ch02m-input-12[]

# tag::ch02m-input-13[]
bash cleanup.sh
unset KUBECONFIG
# end::ch02m-input-13[]
