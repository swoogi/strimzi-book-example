#!/usr/bin/env bash
# Reference commands. Run the relevant blocks manually.
echo 'Reference only. Follow the chapter and run commands manually.' >&2
exit 1

# tag::ch05t-input-01[]
cd examples/ch05-topic-management
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch05-topic-management
# end::ch05t-input-01[]

# tag::ch05t-input-02[]
kubectl -n kafka apply -f manifests/topic-policies.yaml
bash wait-topic.sh orders ready
bash wait-topic.sh order-latest ready
bash topic-state.sh orders
bash topic-state.sh order-latest
# end::ch05t-input-02[]

# tag::ch05t-input-03[]
bash observe-retention.sh
kubectl -n kafka apply -f changes/orders-grown.yaml
bash wait-topic.sh orders ready
bash verify-current-order.sh
bash topic-state.sh orders
# end::ch05t-input-03[]

# tag::ch05t-input-12[]
bash observe-compaction.sh empty
kubectl -n kafka exec -i kafka-client -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9092 \
  --topic order-latest \
  --reader-property parse.key=true \
  --reader-property 'key.separator=|' < data/order-latest-initial.txt
bash observe-compaction.sh before
# end::ch05t-input-12[]

# tag::ch05t-input-13[]
sleep 3
kubectl -n kafka exec -i kafka-client -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9092 \
  --topic order-latest \
  --reader-property parse.key=true \
  --reader-property 'key.separator=|' < data/order-latest-roll.txt
bash observe-compaction.sh after
# end::ch05t-input-13[]

# tag::ch05t-input-14[]
kubectl -n kafka apply -f changes/order-latest-normal.yaml
bash wait-topic.sh order-latest ready
bash observe-compaction.sh restored
bash topic-state.sh order-latest
# end::ch05t-input-14[]

# tag::ch05t-input-04[]
kubectl -n kafka apply -f changes/orders-decrease.yaml
bash wait-topic.sh orders not-ready
bash topic-state.sh orders
kubectl -n kafka apply -f changes/orders-grown.yaml
bash wait-topic.sh orders ready
# end::ch05t-input-04[]

# tag::ch05t-input-05[]
kubectl -n kafka apply -f changes/orders-replicas-one.yaml
bash wait-topic.sh orders not-ready
bash topic-state.sh orders
kubectl -n kafka apply -f changes/orders-grown.yaml
bash wait-topic.sh orders ready
# end::ch05t-input-05[]

# tag::ch05t-input-06[]
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9092 \
  --create --topic legacy.orders --partitions 1 \
  --replication-factor 2 --config cleanup.policy=delete \
  --config retention.ms=86400000
kubectl -n kafka exec -i kafka-client -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9092 \
  --topic legacy.orders < data/legacy-order.txt
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9092 \
  --describe --topic legacy.orders
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9092 \
  --entity-type topics --entity-name legacy.orders --describe
bash verify-record.sh legacy.orders data/legacy-order.txt
# end::ch05t-input-06[]

# tag::ch05t-input-07[]
kubectl -n kafka apply -f manifests/legacy-orders-adopt.yaml
bash wait-topic.sh legacy-orders-adopted ready
bash topic-state.sh legacy-orders-adopted legacy.orders
# end::ch05t-input-07[]

# tag::ch05t-input-08[]
kubectl -n kafka apply -f manifests/legacy-orders-conflict.yaml
bash wait-topic.sh legacy-orders-shadow not-ready
kubectl -n kafka get kafkatopic \
  legacy-orders-adopted legacy-orders-shadow \
  -o custom-columns=NAME:.metadata.name,CREATED:.metadata.creationTimestamp
kubectl -n kafka delete kafkatopic/legacy-orders-shadow \
  --timeout=180s
bash wait-topic.sh legacy-orders-adopted ready
bash verify-topic.sh present legacy.orders
bash verify-record.sh legacy.orders data/legacy-order.txt
# end::ch05t-input-08[]

# tag::ch05t-input-09[]
kubectl -n kafka annotate kafkatopic legacy-orders-adopted \
  strimzi.io/managed=false --overwrite
bash wait-topic.sh legacy-orders-adopted unmanaged
kubectl -n kafka get kafkatopic legacy-orders-adopted \
  -o jsonpath='{.metadata.finalizers}{"\n"}'
kubectl -n kafka delete kafkatopic legacy-orders-adopted \
  --timeout=180s
bash verify-topic.sh present legacy.orders
bash verify-record.sh legacy.orders data/legacy-order.txt
# end::ch05t-input-09[]

# tag::ch05t-input-10[]
kubectl -n kafka get kafkatopic orders \
  -o jsonpath='{.metadata.finalizers}{"\n"}'
kubectl -n kafka delete kafkatopic/orders --timeout=180s
bash verify-topic.sh absent orders
bash verify-topic.sh present legacy.orders
# end::ch05t-input-10[]

# tag::ch05t-input-11[]
bash cleanup.sh
unset KUBECONFIG
# end::ch05t-input-11[]
