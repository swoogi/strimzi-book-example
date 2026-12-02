#!/usr/bin/env bash
set -Eeuo pipefail

LAB_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CLUSTER=strimzi-ch14
source "$LAB_DIR/../common/lab-runtime.sh"

command -v openssl >/dev/null || { echo 'Required command not found: openssl' >&2; exit 1; }
if docker inspect strimzi-ch14-registry >/dev/null 2>&1; then
  echo 'Existing lab registry. Review README and use cleanup.sh first.' >&2
  exit 1
fi

prepare_operator
bash registry.sh

echo 'Creating the TLS and SCRAM protected Kafka cluster (timeout 600s).'
k apply -f manifests/controllers.yaml -f manifests/brokers.yaml -f manifests/kafka.yaml
k wait kafka/commerce-kafka --for=condition=Ready --timeout=600s

echo 'Preparing PostgreSQL and generated lab credentials (timeout 180s).'
admin_password=$(openssl rand -hex 24)
replication_password=$(openssl rand -hex 24)
k create secret generic orders-db-auth \
  --from-literal=admin-password="$admin_password" \
  --from-literal=replication-password="$replication_password" >/dev/null
unset admin_password replication_password
k create configmap orders-db-init --from-file=data/init.sh >/dev/null
k apply -f manifests/postgres.yaml >/dev/null
k rollout status deployment/orders-db --timeout=180s

if k get kafkaconnect orders-connect >/dev/null 2>&1 || \
   k get kafkaconnector orders-source >/dev/null 2>&1; then
  echo 'Connect resources exist before the learning steps.' >&2
  exit 1
fi
finish_setup
