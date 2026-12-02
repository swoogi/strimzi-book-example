#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

user=${1:?Usage: bash wait-user.sh USER}
generation=$(k get kafkauser "$user" -o jsonpath='{.metadata.generation}')
[[ "$generation" =~ ^[0-9]+$ ]] || {
  echo "KafkaUser generation is missing or invalid: $generation" >&2
  exit 1
}
echo "Waiting for $user: generation=$generation, expected Ready=True (timeout: 180s per condition)."
kubectl --context "$CONTEXT" -n "$NAMESPACE" wait "kafkauser/$user" \
  --for=jsonpath='{.status.observedGeneration}'="$generation" --timeout=180s
kubectl --context "$CONTEXT" -n "$NAMESPACE" wait "kafkauser/$user" \
  --for=condition=Ready=True --timeout=180s
snapshot=$(k get kafkauser "$user" -o jsonpath='{.metadata.generation}{"|"}{.status.observedGeneration}{"|"}{range .status.conditions[?(@.type=="Ready")]}{.status}{end}')
echo "Final generation|observedGeneration|Ready: $snapshot"
k get kafkauser "$user" -o jsonpath='{.status.conditions}{"\n"}'
[[ "$snapshot" == "$generation|$generation|True" ]] || {
  echo "KafkaUser state changed during observation: $snapshot" >&2
  exit 1
}
