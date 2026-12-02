#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
export KUBECONFIG="$PWD/.kubeconfig"
context=kind-strimzi-ch03-design
command -v kubectl >/dev/null || { echo 'Required command not found: kubectl' >&2; exit 1; }
[[ -f "$KUBECONFIG" ]] || { echo 'Lab kubeconfig not found. Complete prepare.sh first.' >&2; exit 1; }
k() { kubectl --context "$context" --request-timeout=30s -n kafka "$@"; }
mode=${1:-}
[[ "$mode" == stop-one || "$mode" == stop-second || "$mode" == recover ]] || {
  echo 'Usage: bash change-broker-state.sh {stop-one|stop-second|recover}' >&2
  exit 1
}
recovery_needed=false
restore_on_error() {
  local failure=${1:-$?}
  trap - ERR
  if [[ "$recovery_needed" == true ]]; then
    echo 'The interruption failed; restoring the Cluster Operator to 1 replica.' >&2
    k scale deployment/strimzi-cluster-operator --replicas=1 >&2 || true
    k rollout status deployment/strimzi-cluster-operator --timeout=180s >&2 || true
  fi
  exit "$failure"
}
trap restore_on_error ERR

describe() {
  k exec kafka-client -- /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server commerce-kafka-kafka-bootstrap:9092 --describe --topic orders
}

isr_size() {
  local row isr
  row=$(describe)
  isr=$(sed -n 's/.*Isr: \([^[:space:]]*\).*/\1/p' <<< "$row")
  [[ -n "$isr" ]] || return 1
  awk -F, '{print NF}' <<< "$isr"
}

wait_isr() {
  local expected=$1 size= deadline=$((SECONDS + 90))
  while (( SECONDS < deadline )); do
    if size=$(isr_size); then
      :
    else
      size=unknown
    fi
    [[ "$size" == "$expected" ]] && { describe; return 0; }
    sleep 2
  done
  echo "Timed out waiting for ISR size $expected; last observed size: ${size:-unknown}." >&2
  return 1
}

wait_pool_count() {
  local pool=$1 expected=$2 names= count= deadline=$((SECONDS + 300))
  while (( SECONDS < deadline )); do
    names=$(k get pods -l "strimzi.io/cluster=commerce-kafka,strimzi.io/pool-name=$pool" \
      -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')
    count=$(awk 'NF {count++} END {print count+0}' <<< "$names")
    [[ "$count" == "$expected" ]] && return 0
    sleep 2
  done
  echo "Timed out waiting for $expected $pool Pods; last observed count: ${count:-unknown}." >&2
  return 1
}

if [[ "$mode" == recover ]]; then
  recovery_needed=true
  echo 'Restoring the Cluster Operator so it recreates the two absent broker Pods.'
  k scale deployment/strimzi-cluster-operator --replicas=1
  k rollout status deployment/strimzi-cluster-operator --timeout=180s
  wait_pool_count brokers 3
  wait_pool_count controllers 3
  k wait pod -l 'strimzi.io/cluster=commerce-kafka,strimzi.io/pool-name=brokers' \
    --for=condition=Ready --timeout=300s
  k wait pod -l 'strimzi.io/cluster=commerce-kafka,strimzi.io/pool-name=controllers' \
    --for=condition=Ready --timeout=300s
  wait_isr 3
  recovery_needed=false
  echo 'Recovery complete: three broker and three controller Pods are Ready, and orders ISR is 3.'
  exit 0
fi

operator_replicas=$(k get deployment strimzi-cluster-operator -o jsonpath='{.spec.replicas}')
if [[ "$mode" == stop-one ]]; then
  [[ "$operator_replicas" == 1 ]] || { echo "Expected Cluster Operator replicas 1; observed $operator_replicas." >&2; exit 1; }
  [[ $(isr_size) == 3 ]] || { echo 'Expected orders ISR size 3 before the first interruption.' >&2; exit 1; }
  echo 'Temporarily scaling the Cluster Operator to 0 so deleted Pods stay absent during this controlled check.'
  k scale deployment/strimzi-cluster-operator --replicas=0
  recovery_needed=true
  k wait pod -l name=strimzi-cluster-operator --for=delete --timeout=180s
else
  [[ "$operator_replicas" == 0 ]] || { echo "Expected Cluster Operator replicas 0; observed $operator_replicas." >&2; exit 1; }
  recovery_needed=true
  [[ $(isr_size) == 2 ]] || {
    echo 'Expected orders ISR size 2 before the second interruption.' >&2
    restore_on_error 1
  }
fi

row=$(describe)
leader=$(sed -n 's/.*Leader: \([^[:space:]]*\).*/\1/p' <<< "$row")
replicas=$(sed -n 's/.*Replicas: \([^[:space:]]*\).*/\1/p' <<< "$row")
target=
IFS=',' read -r -a ids <<< "$replicas"
for id in "${ids[@]}"; do
  if [[ "$id" != "$leader" ]] && k get pod "commerce-kafka-brokers-$id" >/dev/null 2>&1; then
    target="commerce-kafka-brokers-$id"
    break
  fi
done
[[ -n "$target" ]] || {
  echo 'No running follower broker Pod found; no Pod was deleted.' >&2
  restore_on_error 1
}
printf 'Keeping leader %s and deleting follower Pod %s. Its PVC is retained.\n' "$leader" "$target"
k delete pod "$target" --wait=true --timeout=180s
if [[ "$mode" == stop-one ]]; then
  wait_isr 2
  recovery_needed=false
  echo 'First interruption complete: orders ISR is 2. The Cluster Operator remains scaled to 0.'
else
  wait_isr 1
  recovery_needed=false
  echo 'Second interruption complete: orders ISR is 1. The Cluster Operator remains scaled to 0.'
fi
