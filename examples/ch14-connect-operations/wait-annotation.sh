#!/usr/bin/env bash
set -Eeuo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
annotation=${1:-}
case "$annotation" in
  strimzi.io/restart|strimzi.io/restart-task|strimzi.io/connector-offsets) ;;
  *) echo 'Usage: bash wait-annotation.sh strimzi.io/restart|strimzi.io/restart-task|strimzi.io/connector-offsets' >&2; exit 1 ;;
esac

echo "Waiting up to 300s for the operator to consume $annotation."
deadline=$((SECONDS + 300))
while (( SECONDS < deadline )); do
  value=$(k get kafkaconnector orders-source \
    -o "go-template={{index .metadata.annotations \"$annotation\"}}") || {
    echo "Cannot read orders-source while waiting for $annotation." >&2
    exit 1
  }
  if [[ -z "$value" || "$value" == '<no value>' ]]; then
    echo "Annotation consumed: $annotation."
    exit 0
  fi
  sleep 5
done
echo "Timed out waiting for $annotation to be consumed." >&2
k get kafkaconnector orders-source -o yaml >&2 || true
exit 1
