#!/usr/bin/env bash
set -Eeuo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
expected=${1:-}
case "$expected" in
  RUNNING|PAUSED|STOPPED) ;;
  *) echo 'Usage: bash wait-connector-state.sh RUNNING|PAUSED|STOPPED' >&2; exit 1 ;;
esac

echo "Waiting up to 300s for connector and tasks to reach $expected."
deadline=$((SECONDS + 300))
while (( SECONDS < deadline )); do
  generation=$(k get kafkaconnector orders-source -o jsonpath='{.metadata.generation}' 2>/dev/null || true)
  observed=$(k get kafkaconnector orders-source -o jsonpath='{.status.observedGeneration}' 2>/dev/null || true)
  connector=$(k get kafkaconnector orders-source -o jsonpath='{.status.connectorStatus.connector.state}' 2>/dev/null || true)
  tasks=$(k get kafkaconnector orders-source -o jsonpath='{range .status.connectorStatus.tasks[*]}{.state}{" "}{end}' 2>/dev/null || true)
  if [[ -n "$generation" && "$generation" == "$observed" && "$connector" == "$expected" ]]; then
    if [[ "$expected" == STOPPED && -z "$tasks" ]] || \
       [[ "$expected" == RUNNING && "$tasks" == *RUNNING* ]] || \
       [[ "$expected" == PAUSED && "$tasks" == *PAUSED* ]]; then
      echo "Connector state: $connector; task states: ${tasks:-none}; observed generation: $observed."
      exit 0
    fi
  fi
  sleep 5
done

echo "Timed out: connector=$connector tasks=${tasks:-none} generation=$generation observed=$observed." >&2
k get kafkaconnector orders-source -o yaml >&2 || true
exit 1
