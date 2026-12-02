#!/usr/bin/env bash
set -Eeuo pipefail

LAB_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CLUSTER=strimzi-ch15
source "$LAB_DIR/../common/lab-runtime.sh"

prepare_operator

echo 'Creating the TLS and SCRAM protected Kafka cluster (timeout 600s).'
k apply -f manifests/controllers.yaml -f manifests/brokers.yaml -f manifests/kafka.yaml
k wait kafka/commerce-kafka --for=condition=Ready --timeout=600s

echo 'Creating the Bridge user and the lab topics (timeout 180s).'
k apply -f manifests/users.yaml -f manifests/topics.yaml
k wait kafkauser/bridge-client kafkauser/kafka-observer \
  --for=condition=Ready --timeout=180s
k wait kafkatopic/orders kafkatopic/restricted-orders \
  --for=condition=Ready --timeout=180s

if k get kafkabridge orders-http >/dev/null 2>&1; then
  echo 'KafkaBridge exists before the learning steps.' >&2
  exit 1
fi

finish_setup
