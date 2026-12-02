#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

for broker in 0 1; do
  endpoint="http://commerce-kafka-brokers-${broker}.commerce-kafka-kafka-brokers:9404/metrics"
  metrics=$(k exec kafka-client -- curl --fail --silent --show-error \
    --connect-timeout 5 --max-time 20 "$endpoint")
  grep -q '^kafka_server_replicamanager_underreplicatedpartitions ' <<<"$metrics"
  echo "Broker $broker JMX endpoint exposes under-replicated partitions."
done
echo 'Both broker JMX endpoints expose the selected metric family.'
