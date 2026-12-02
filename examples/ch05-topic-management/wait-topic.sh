#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

resource=${1:-}
expected=${2:-}
case "$expected" in
  ready) condition_type=Ready; condition_status=True ;;
  not-ready) condition_type=Ready; condition_status=False ;;
  unmanaged) condition_type=Unmanaged; condition_status=True ;;
  *)
    echo 'Usage: bash wait-topic.sh RESOURCE ready|not-ready|unmanaged' >&2
    exit 2
    ;;
esac
[[ -n "$resource" ]] || {
  echo 'KafkaTopic resource name is required.' >&2
  exit 2
}

diagnose() {
  echo "Topic wait failed for $resource. Inspect its declaration and conditions." >&2
  k get kafkatopic "$resource" -o yaml >&2 || true
}
trap diagnose ERR

generation=$(k get kafkatopic "$resource" -o jsonpath='{.metadata.generation}')
[[ "$generation" =~ ^[0-9]+$ ]] || {
  echo 'KafkaTopic generation is missing or invalid.' >&2
  exit 1
}
printf 'Waiting for %s: generation=%s, expected %s=%s (timeout: 180s per condition).\n' \
  "$resource" "$generation" "$condition_type" "$condition_status"
k wait kafkatopic/"$resource" \
  --for=jsonpath='{.status.observedGeneration}'="$generation" --timeout=180s
k wait kafkatopic/"$resource" \
  --for=condition="$condition_type"="$condition_status" --timeout=180s
snapshot=$(k get kafkatopic "$resource" \
  -o jsonpath='{.metadata.generation}{"|"}{.status.observedGeneration}{"|"}{.status.conditions[?(@.type=="'"$condition_type"'")].status}')
printf 'Final generation|observedGeneration|%s: %s\n' "$condition_type" "$snapshot"
[[ "$snapshot" == "$generation|$generation|$condition_status" ]] || {
  echo 'Topic state changed during observation. Inspect it before proceeding.' >&2
  exit 1
}
k get kafkatopic "$resource" -o jsonpath='{.status.conditions}{"\n"}'
