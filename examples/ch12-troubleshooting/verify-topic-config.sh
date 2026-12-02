#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab
expected=${1:?Usage: bash verify-topic-config.sh EXPECTED_MAX_MESSAGE_BYTES}
[[ "$expected" =~ ^[0-9]+$ ]] || {
  echo 'EXPECTED_MAX_MESSAGE_BYTES must be a positive integer.' >&2
  exit 1
}

deadline=$((SECONDS + 180))
while (( SECONDS < deadline )); do
  generation=$(k get kafkatopic priority-orders -o jsonpath='{.metadata.generation}')
  observed=$(k get kafkatopic priority-orders -o jsonpath='{.status.observedGeneration}')
  ready=$(k get kafkatopic priority-orders -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')
  actual=$(k exec kafka-client -- /opt/kafka/bin/kafka-configs.sh \
    --bootstrap-server "$BOOTSTRAP" --entity-type topics \
    --entity-name priority-orders --describe 2>/dev/null | \
    sed -n 's/.*max.message.bytes=\([0-9][0-9]*\).*/\1/p' | head -n 1)
  if [[ "$generation" == "$observed" && "$ready" == True && "$actual" == "$expected" ]]; then
    printf 'generation=%s observedGeneration=%s Ready=%s actual.max.message.bytes=%s\n' \
      "$generation" "$observed" "$ready" "$actual"
    exit 0
  fi
  sleep 2
done

printf 'Topic policy did not converge: generation=%s observedGeneration=%s Ready=%s actual.max.message.bytes=%s expected=%s\n' \
  "$generation" "$observed" "$ready" "${actual:-unset}" "$expected" >&2
exit 1
