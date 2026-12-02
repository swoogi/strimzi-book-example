#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

mode=${1:-normal}
case "$mode" in
  normal) expected='0=127.0.0.1:19093,1=127.0.0.1:19094' ;;
  bad) expected='0=127.0.0.1:19993,1=127.0.0.1:19994' ;;
  *) echo 'Usage: bash inspect-external.sh {normal|bad}' >&2; exit 2 ;;
esac

echo 'External listener Services:'
k get service commerce-kafka-kafka-external-bootstrap \
  commerce-kafka-brokers-0 commerce-kafka-brokers-1 \
  -o custom-columns='NAME:.metadata.name,TYPE:.spec.type,SERVICE-PORT:.spec.ports[0].port,NODE-PORT:.spec.ports[0].nodePort'
echo 'Kafka listener status (advertisedHost plus the NodePort, not the macOS hostPort):'
k get kafka commerce-kafka -o jsonpath='{.status.listeners}'
printf '\n'
"$HOST_PYTHON" host-client.py probe
"$HOST_PYTHON" host-client.py metadata --expect "$expected"
