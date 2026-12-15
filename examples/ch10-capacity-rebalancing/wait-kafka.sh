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

echo 'Waiting for the Cruise Control deployment and checking the running image and JAR (300s rollout timeout).'
k rollout status deployment/commerce-kafka-cruise-control --timeout=300s
cc_pod=$(k get pods -l strimzi.io/name=commerce-kafka-cruise-control -o name)
if [[ -z "$cc_pod" || "$cc_pod" == *$'\n'* ]]; then
  echo 'Expected one Cruise Control Pod. Check the deployment and Pod list before continuing.' >&2
  exit 1
fi
image=$(k get "$cc_pod" -o jsonpath='{.spec.containers[?(@.name=="cruise-control")].image}')
jar=$(k --request-timeout=30s exec "$cc_pod" -c cruise-control -- sh -ec '
  set -- /opt/cruise-control/libs/cruise-control-[0-9]*.jar
  [ "$#" -eq 1 ] && [ -f "$1" ] || { echo "Expected one Cruise Control server JAR." >&2; exit 1; }
  printf "%s\n" "${1##*/}"
')
printf 'Cruise Control: pod=%s image=%s jar=%s\n' "$cc_pod" "$image" "$jar"
if [[ "$image" != quay.io/strimzi/kafka:1.4.0-kafka-4.4.0 || "$jar" != cruise-control-3.1.0.jar ]]; then
  echo 'Unexpected Cruise Control version. Check the Operator image settings before loading data.' >&2
  exit 1
fi
