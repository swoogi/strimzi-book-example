#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
export KUBECONFIG="$PWD/.kubeconfig"
context=kind-strimzi-ch02-model
command -v kubectl >/dev/null || { echo 'Required command not found: kubectl' >&2; exit 1; }
[[ -f "$KUBECONFIG" ]] || { echo 'Lab kubeconfig not found. Complete prepare.sh first.' >&2; exit 1; }
k() { kubectl --context "$context" --request-timeout=15s "$@"; }
trap 'echo "Scope inspection failed. Check the lab connection and operator resources." >&2' ERR

show_access() {
  local label=$1
  shift
  local answer
  if answer=$(k auth can-i "$@" 2>&1); then
    :
  else
    :
  fi
  if [[ "$answer" != yes && "$answer" != no ]]; then
    printf '%s: authorization query failed: %s\n' "$label" "$answer" >&2
    return 1
  fi
  printf '%s: %s\n' "$label" "$answer"
}

echo 'Cluster Operator: deployment location and watched namespace'
k -n strimzi-system get deployment strimzi-cluster-operator \
  -o jsonpath='namespace={.metadata.namespace}{"\n"}serviceAccount={.spec.template.spec.serviceAccountName}{"\n"}STRIMZI_NAMESPACE={.spec.template.spec.containers[0].env[?(@.name=="STRIMZI_NAMESPACE")].value}{"\n"}'

echo 'Entity Operator: containers, watched namespace, and Topic Operator selector'
k -n kafka get deployment model-kafka-entity-operator \
  -o jsonpath='namespace={.metadata.namespace}{"\n"}containers={.spec.template.spec.containers[*].name}{"\n"}[topic-operator] STRIMZI_NAMESPACE={.spec.template.spec.containers[?(@.name=="topic-operator")].env[?(@.name=="STRIMZI_NAMESPACE")].value} STRIMZI_RESOURCE_LABELS={.spec.template.spec.containers[?(@.name=="topic-operator")].env[?(@.name=="STRIMZI_RESOURCE_LABELS")].value}{"\n"}[user-operator] STRIMZI_NAMESPACE={.spec.template.spec.containers[?(@.name=="user-operator")].env[?(@.name=="STRIMZI_NAMESPACE")].value} STRIMZI_LABELS={.spec.template.spec.containers[?(@.name=="user-operator")].env[?(@.name=="STRIMZI_LABELS")].value}{"\n"}'

echo 'RoleBindings in kafka: subject namespace and granted role'
k -n kafka get rolebinding strimzi-cluster-operator \
  strimzi-cluster-operator-watched \
  strimzi-cluster-operator-entity-operator-delegation \
  -o custom-columns='NAME:.metadata.name,SUBJECT_NS:.subjects[0].namespace,ROLE:.roleRef.name'

echo 'Service account authorization: kafka then outside'
show_access 'Cluster Operator can list Kafka in kafka' \
  --as=system:serviceaccount:strimzi-system:strimzi-cluster-operator \
  list kafkas.kafka.strimzi.io -n kafka
show_access 'Cluster Operator can list Kafka in outside' \
  --as=system:serviceaccount:strimzi-system:strimzi-cluster-operator \
  list kafkas.kafka.strimzi.io -n outside
show_access 'Topic Operator can list KafkaTopic in kafka' \
  --as=system:serviceaccount:kafka:model-kafka-entity-operator \
  list kafkatopics.kafka.strimzi.io -n kafka
show_access 'Topic Operator can list KafkaTopic in outside' \
  --as=system:serviceaccount:kafka:model-kafka-entity-operator \
  list kafkatopics.kafka.strimzi.io -n outside

echo 'Scope inspection complete. Compare deployment, watch configuration, and authorization separately.'
