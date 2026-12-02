#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

set +e
printf '{"probe":"trigger-enospc"}\n' | k exec -i kafka-client -- \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server "$BOOTSTRAP" \
  --topic storage-failure-probe --command-property acks=all \
  --command-property delivery.timeout.ms=10000 \
  --command-property request.timeout.ms=5000 >.state/trigger.stdout 2>.state/trigger.stderr
status=$?
set -e
printf 'trigger_exit=%s\n' "$status"
cat .state/trigger.stderr
exit 0
