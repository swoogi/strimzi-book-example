#!/usr/bin/env bash
# This file is a chapter command reference. Run each tagged block separately.
echo 'Do not execute this file. Follow the chapter or README step by step.' >&2
exit 1

# tag::ch15-input-01[]
cd examples/ch15-bridge-operations
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch15
# end::ch15-input-01[]

# tag::ch15-input-02[]
kubectl -n kafka apply -f manifests/bridge.yaml
kubectl -n kafka wait kafkabridge/orders-http \
  --for=condition=Ready --timeout=300s
kubectl -n kafka apply -f manifests/client.yaml
kubectl -n kafka wait pod/kafka-client \
  --for=condition=Ready --timeout=180s
kubectl -n kafka get kafkabridge,pods,service
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9093 \
  --command-config /tmp/client.properties --topic orders
# end::ch15-input-02[]

# tag::ch15-input-03[]
cd examples/ch15-bridge-operations
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch15
kubectl -n kafka port-forward --address 127.0.0.1 \
  service/orders-http-bridge-service 18080:8080
# end::ch15-input-03[]

# tag::ch15-input-04[]
export BRIDGE_URL=http://127.0.0.1:18080
curl --max-time 10 -fsS -i "$BRIDGE_URL/"
# end::ch15-input-04[]

# tag::ch15-input-05[]
curl --max-time 30 -fsS -i -X POST \
  "$BRIDGE_URL/topics/orders" \
  -H 'Content-Type: application/vnd.kafka.json.v2+json' \
  --data-binary @data/produce-initial.json
# end::ch15-input-05[]

# tag::ch15-input-06[]
curl --max-time 10 -fsS -i -X POST \
  "$BRIDGE_URL/consumers/delivery-http-group" \
  -H 'Content-Type: application/vnd.kafka.v2+json' \
  --data-binary @data/consumer.json
export CONSUMER_URL="$BRIDGE_URL/consumers/delivery-http-group"
export CONSUMER_URL="$CONSUMER_URL/instances/delivery-http"
curl --max-time 10 -fsS -i -X POST "$CONSUMER_URL/subscription" \
  -H 'Content-Type: application/vnd.kafka.v2+json' \
  --data-binary @data/subscription.json
# end::ch15-input-06[]

# tag::ch15-input-07[]
curl --max-time 15 -fsS -i \
  "$CONSUMER_URL/records?timeout=1000" \
  -H 'Accept: application/vnd.kafka.json.v2+json'
# end::ch15-input-07[]

# tag::ch15-input-08[]
curl --max-time 10 -fsS -i -X POST "$CONSUMER_URL/offsets" \
  -H 'Content-Type: application/vnd.kafka.v2+json' -d '{}'
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9093 \
  --command-config /tmp/client.properties \
  --group delivery-http-group --describe
# end::ch15-input-08[]

# tag::ch15-input-09[]
curl --max-time 10 -fsS -i -X DELETE "$CONSUMER_URL"
curl --max-time 10 -sS -i "$CONSUMER_URL/records" \
  -H 'Accept: application/vnd.kafka.json.v2+json'
# end::ch15-input-09[]

# tag::ch15-input-10a[]
curl --max-time 30 -fsS -i -X POST \
  "$BRIDGE_URL/topics/orders" \
  -H 'Content-Type: application/vnd.kafka.json.v2+json' \
  --data-binary @data/produce-resume.json
# end::ch15-input-10a[]

# tag::ch15-input-10b[]
curl --max-time 10 -fsS -i -X POST \
  "$BRIDGE_URL/consumers/delivery-http-group" \
  -H 'Content-Type: application/vnd.kafka.v2+json' \
  --data-binary @data/consumer.json
curl --max-time 10 -fsS -i -X POST "$CONSUMER_URL/subscription" \
  -H 'Content-Type: application/vnd.kafka.v2+json' \
  --data-binary @data/subscription.json
# end::ch15-input-10b[]

# tag::ch15-input-10c[]
curl --max-time 15 -fsS -i \
  "$CONSUMER_URL/records?timeout=1000" \
  -H 'Accept: application/vnd.kafka.json.v2+json'
# end::ch15-input-10c[]

# tag::ch15-input-11[]
curl --max-time 10 -fsS -i -X POST "$CONSUMER_URL/offsets" \
  -H 'Content-Type: application/vnd.kafka.v2+json' -d '{}'
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9093 \
  --command-config /tmp/client.properties \
  --group delivery-http-group --describe
# end::ch15-input-11[]

# tag::ch15-input-12[]
curl --max-time 10 -sS -i -X POST "$BRIDGE_URL/topics/orders" \
  -H 'Content-Type: text/plain' \
  --data-binary @data/produce-resume.json
# end::ch15-input-12[]

# tag::ch15-input-13[]
curl --max-time 30 -sS -i -X POST \
  "$BRIDGE_URL/topics/restricted-orders" \
  -H 'Content-Type: application/vnd.kafka.json.v2+json' \
  --data-binary @data/produce-resume.json
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9093 \
  --command-config /tmp/client.properties --topic restricted-orders
kubectl -n kafka logs deployment/orders-http-bridge --tail=80
# end::ch15-input-13[]

# tag::ch15-input-14[]
bash cleanup.sh
unset KUBECONFIG BRIDGE_URL CONSUMER_URL
# end::ch15-input-14[]
