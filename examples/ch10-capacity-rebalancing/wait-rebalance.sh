#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

expected=${1:-}
name=${2:-}
case "$expected:$name" in
  proposal:add-broker-3|ready:add-broker-3|proposal:remove-broker-3|ready:remove-broker-3) ;;
  *)
    echo 'Usage: bash wait-rebalance.sh proposal|ready add-broker-3|remove-broker-3' >&2
    exit 1
    ;;
esac

case "$name" in
  add-broker-3) expected_mode=add-brokers ;;
  remove-broker-3) expected_mode=remove-brokers ;;
esac
case "$expected" in
  proposal) expected_condition=ProposalReady ;;
  ready) expected_condition=Ready ;;
esac

generation=$(k get kafkarebalance "$name" -o jsonpath='{.metadata.generation}')
mode=$(k get kafkarebalance "$name" -o jsonpath='{.spec.mode}')
brokers=$(k get kafkarebalance "$name" -o jsonpath='{.spec.brokers}')
[[ "$mode" == "$expected_mode" && "$brokers" == '[3]' ]] || {
  echo "Unexpected KafkaRebalance target: mode=$mode brokers=$brokers." >&2
  exit 1
}

echo "Waiting for $name generation $generation and $expected_condition=True (900s)."
deadline=$((SECONDS + 900))
condition=
observed=
annotation=
while (( SECONDS < deadline )); do
  condition=$(k get kafkarebalance "$name" -o jsonpath='{.status.conditions[0].type}')
  condition_status=$(k get kafkarebalance "$name" -o jsonpath='{.status.conditions[0].status}')
  observed=$(k get kafkarebalance "$name" -o jsonpath='{.status.observedGeneration}')
  annotation=$(k get kafkarebalance "$name" \
    -o jsonpath='{.metadata.annotations.strimzi\.io/rebalance}')
  if [[ "$condition" == "$expected_condition" && "$condition_status" == True && \
        "$observed" == "$generation" && -z "$annotation" ]]; then
    if [[ "$expected" == proposal ]]; then
      data_to_move=$(k get kafkarebalance "$name" \
        -o jsonpath='{.status.optimizationResult.dataToMoveMB}')
      movements=$(k get kafkarebalance "$name" \
        -o jsonpath='{.status.optimizationResult.numReplicaMovements}')
      monitored=$(k get kafkarebalance "$name" \
        -o jsonpath='{.status.optimizationResult.monitoredPartitionsPercentage}')
      [[ "$data_to_move" =~ ^[0-9]+$ && "$data_to_move" -gt 0 && \
            "$movements" =~ ^[0-9]+$ && "$movements" -gt 0 && \
            "$monitored" == 100 ]] || {
        echo "Proposal lacks observable movement or a complete model: dataToMoveMB=$data_to_move replicaMovements=$movements monitoredPartitionsPercentage=$monitored." >&2
        exit 1
      }
    fi
    k get kafkarebalance "$name"
    printf 'KafkaRebalance verified: name=%s mode=%s brokers=%s condition=%s generation=%s\n' \
      "$name" "$mode" "$brokers" "$condition" "$observed"
    if [[ "$expected" == proposal ]]; then
      printf 'Proposal verified: dataToMoveMB=%s replicaMovements=%s monitoredPartitionsPercentage=%s\n' \
        "$data_to_move" "$movements" "$monitored"
    fi
    exit 0
  fi
  sleep 2
done

k get kafkarebalance "$name" -o yaml >&2 || true
echo "KafkaRebalance did not reach the expected current-generation state: expected=$expected_condition observed=$condition generation=$observed/$generation annotation=${annotation:-absent}." >&2
exit 1
