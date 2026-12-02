#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

old_session=${1:-}
[[ "$old_session" =~ ^[0-9a-f-]{36}$ ]] || {
  echo 'Usage: bash wait-refreshed.sh OLD_SESSION_ID' >&2
  exit 1
}

name=add-broker-3
generation=$(k get kafkarebalance "$name" -o jsonpath='{.metadata.generation}')
mode=$(k get kafkarebalance "$name" -o jsonpath='{.spec.mode}')
brokers=$(k get kafkarebalance "$name" -o jsonpath='{.spec.brokers}')
[[ "$mode" == add-brokers && "$brokers" == '[3]' ]] || {
  echo "Unexpected KafkaRebalance target: mode=$mode brokers=$brokers." >&2
  exit 1
}

echo 'Waiting for a distinct current-generation ProposalReady after refresh (900s).'
deadline=$((SECONDS + 900))
condition=
session=
observed=
annotation=
while (( SECONDS < deadline )); do
  condition=$(k get kafkarebalance "$name" -o jsonpath='{.status.conditions[0].type}')
  condition_status=$(k get kafkarebalance "$name" -o jsonpath='{.status.conditions[0].status}')
  session=$(k get kafkarebalance "$name" -o jsonpath='{.status.sessionId}')
  observed=$(k get kafkarebalance "$name" -o jsonpath='{.status.observedGeneration}')
  annotation=$(k get kafkarebalance "$name" \
    -o jsonpath='{.metadata.annotations.strimzi\.io/rebalance}')
  if [[ "$condition" == ProposalReady && "$condition_status" == True && \
        "$session" != "$old_session" && "$observed" == "$generation" && \
        -z "$annotation" ]]; then
    data_to_move=$(k get kafkarebalance "$name" \
      -o jsonpath='{.status.optimizationResult.dataToMoveMB}')
    movements=$(k get kafkarebalance "$name" \
      -o jsonpath='{.status.optimizationResult.numReplicaMovements}')
    monitored=$(k get kafkarebalance "$name" \
      -o jsonpath='{.status.optimizationResult.monitoredPartitionsPercentage}')
    [[ "$data_to_move" =~ ^[0-9]+$ && "$data_to_move" -gt 0 && \
          "$movements" =~ ^[0-9]+$ && "$movements" -gt 0 && \
          "$monitored" == 100 ]] || {
      echo "Refreshed proposal lacks observable movement or a complete model: dataToMoveMB=$data_to_move replicaMovements=$movements monitoredPartitionsPercentage=$monitored." >&2
      exit 1
    }
    printf 'Refreshed proposal verified: old_session=%s new_session=%s dataToMoveMB=%s replicaMovements=%s\n' \
      "$old_session" "$session" "$data_to_move" "$movements"
    exit 0
  fi
  sleep 2
done

k get kafkarebalance "$name" -o yaml >&2 || true
echo "Distinct refreshed proposal not observed: condition=$condition session=$session generation=$observed/$generation annotation=${annotation:-absent}." >&2
exit 1
