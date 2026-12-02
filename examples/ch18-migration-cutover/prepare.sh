#!/usr/bin/env bash
set -Eeuo pipefail

LAB_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CLUSTER=strimzi-ch18
source "$LAB_DIR/../common/lab-runtime.sh"

command -v openssl >/dev/null || { echo 'Required command not found: openssl' >&2; exit 1; }
prepare_operator

echo 'Generating short-lived mTLS identities for the independently managed source.'
bash generate-source-security.sh
security_dir="$LAB_DIR/.state/security"
k create secret generic source-ca \
  --from-file=ca.crt="$security_dir/ca.crt" \
  --from-file=client.truststore.p12="$security_dir/client.truststore.p12" >/dev/null
k create secret generic source-kafka-server \
  --from-file=source.keystore.p12="$security_dir/server/source.keystore.p12" \
  --from-file=source.truststore.p12="$security_dir/server/source.truststore.p12" \
  --from-file=keystore.password="$security_dir/server/keystore.password" \
  --from-file=key.password="$security_dir/server/key.password" \
  --from-file=truststore.password="$security_dir/server/truststore.password" >/dev/null
for name in source-admin source-producer source-shipping mm2-source source-denied; do
  k create secret generic "$name" \
    --from-file=tls.crt="$security_dir/$name/tls.crt" \
    --from-file=tls.key="$security_dir/$name/tls.key" \
    --from-file=client.keystore.p12="$security_dir/$name/client.keystore.p12" >/dev/null
done

echo 'Creating the independent source and Strimzi target Kafka clusters (timeout 600s).'
docker pull apache/kafka:4.3.1@sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837 >/dev/null
k apply -f manifests/source-kafka.yaml
k apply -f manifests/controllers.yaml -f manifests/brokers.yaml -f manifests/target-kafka.yaml
k rollout status deployment/source-kafka --timeout=300s
k wait kafka/target-kafka --for=condition=Ready --timeout=600s

echo 'Creating target users with separate replication, shipping, writing, and observation permissions.'
k apply -f manifests/target-users.yaml
k wait kafkauser/mm2-target kafkauser/target-shipping kafkauser/target-writer kafkauser/target-observer \
  --for=condition=Ready --timeout=180s
k apply -f manifests/client.yaml
k wait pod/kafka-client --for=condition=Ready --timeout=180s
deadline=$((SECONDS + 30))
until k exec kafka-client -- test -f /tmp/client/source-admin.properties; do
  (( SECONDS < deadline )) || { echo 'Client configuration did not become ready.' >&2; exit 1; }
  sleep 1
done

echo 'Creating the three-partition source orders topic and source ACLs.'
k exec kafka-client -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server source-kafka:9093 --command-config /tmp/client/source-admin.properties \
  --create --topic orders --partitions 3 --replication-factor 1 \
  --config retention.ms=86400000
bash source-acls.sh add

echo 'Installing the bounded teaching clients without starting source traffic.'
k create configmap ch18-app-code \
  --from-file=ResidentProducer.java=apps/ResidentProducer.java \
  --from-file=HoldingConsumer.java=apps/HoldingConsumer.java
k create configmap ch18-order-data \
  --from-file=data/orders-initial.jsonl \
  --from-file=data/orders-boundary-a.jsonl \
  --from-file=data/orders-rollback.jsonl \
  --from-file=data/orders-boundary-b.jsonl
k apply -f manifests/source-apps.yaml
k create configmap cutover-state \
  --from-literal=phase=PRE_CUTOVER \
  --from-literal=decision=NONE \
  --from-literal=target_activity=NONE

echo 'Starting MirrorMaker 2 against empty source and target topics.'
k apply -f manifests/mirror.yaml
bash wait-mm2.sh source
bash wait-offsets.sh source 0
bash wait-offsets.sh target 0
finish_setup
