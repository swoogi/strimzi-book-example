#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

user=${1:?Usage: bash wait-user.sh USER}
expected_generation=$(k get kafkauser "$user" -o jsonpath='{.metadata.generation}')
deadline=$((SECONDS + 180))
while (( SECONDS < deadline )); do
  snapshot=$(k get kafkauser "$user" -o jsonpath='{.metadata.generation}{"|"}{.status.observedGeneration}{"|"}{range .status.conditions[?(@.type=="Ready")]}{.status}{end}')
  [[ "$snapshot" == "$expected_generation|$expected_generation|True" ]] && exit 0
  current=${snapshot%%|*}
  [[ "$current" == "$expected_generation" ]] || {
    echo "KafkaUser $user changed while waiting: expected=$expected_generation current=$current" >&2
    exit 1
  }
  sleep 2
done
echo "Timed out waiting for KafkaUser $user generation $expected_generation: $snapshot" >&2
exit 1
