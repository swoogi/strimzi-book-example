#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
export KUBECONFIG="$PWD/.kubeconfig"
context=kind-strimzi-ch02-model
command -v kubectl >/dev/null || { echo 'Required command not found: kubectl' >&2; exit 1; }
[[ -f "$KUBECONFIG" ]] || { echo 'Lab kubeconfig not found. Complete prepare.sh first.' >&2; exit 1; }
k() { kubectl --context "$context" --request-timeout=15s -n kafka "$@"; }

diagnose() {
  echo 'Topic wait failed. Inspect the declaration and conditions before proceeding.' >&2
  k get kafkatopic orders -o yaml >&2 || true
}
trap diagnose ERR

expected=${1:-}
case "$expected" in
  ready) condition=True ;;
  not-ready) condition=False ;;
  *) echo 'Usage: bash wait-topic.sh ready|not-ready' >&2; exit 2 ;;
esac
generation=$(k get kafkatopic orders -o jsonpath='{.metadata.generation}')
[[ "$generation" =~ ^[0-9]+$ ]] || { echo 'KafkaTopic generation is missing or invalid.' >&2; exit 1; }
printf 'Waiting for orders: generation=%s, expected Ready=%s (timeout: 180s per condition).\n' \
  "$generation" "$condition"
kubectl --context "$context" -n kafka wait kafkatopic/orders \
  --for=jsonpath='{.status.observedGeneration}'="$generation" --timeout=180s
kubectl --context "$context" -n kafka wait kafkatopic/orders \
  --for=condition=Ready="$condition" --timeout=180s
snapshot=$(k get kafkatopic orders \
  -o jsonpath='{.metadata.generation}{"|"}{.status.observedGeneration}{"|"}{.status.conditions[?(@.type=="Ready")].status}')
printf 'Final generation|observedGeneration|Ready: %s\n' "$snapshot"
k get kafkatopic orders -o jsonpath='{.status.conditions}{"\n"}'
[[ "$snapshot" == "$generation|$generation|$condition" ]] || {
  echo 'Topic state changed during observation. Inspect it before proceeding.' >&2
  exit 1
}
if [[ "$condition" == False ]]; then
  echo 'Expected failure state observed. The requested partition decrease was not applied.'
else
  echo 'Expected Ready state observed. Verify the actual Kafka configuration next.'
fi
