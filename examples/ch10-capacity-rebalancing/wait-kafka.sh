#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
generation=$(k get kafka commerce-kafka -o jsonpath='{.metadata.generation}')
echo "Waiting for Kafka generation $generation and Ready=True (600s each)."
k wait kafka/commerce-kafka \
  --for="jsonpath={.status.observedGeneration}=$generation" --timeout=600s
k wait kafka/commerce-kafka --for=condition=Ready --timeout=600s
current=$(k get kafka commerce-kafka -o jsonpath='{.metadata.generation}')
[[ "$current" == "$generation" ]] || { echo 'Kafka changed during the wait.' >&2; exit 1; }
k get kafka commerce-kafka
