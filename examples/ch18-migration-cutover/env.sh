#!/usr/bin/env bash
set -Eeuo pipefail

LAB_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CLUSTER=strimzi-ch18
source "$LAB_DIR/../common/lab-runtime.sh"
require_target

source_bootstrap=source-kafka:9093
target_bootstrap=target-kafka-kafka-bootstrap:9093
source_admin_config=/tmp/client/source-admin.properties
source_producer_config=/tmp/client/source-producer.properties
source_shipping_config=/tmp/client/source-shipping.properties
source_denied_config=/tmp/client/source-denied.properties
target_shipping_config=/tmp/client/target-shipping.properties
target_observer_config=/tmp/client/target-observer.properties
target_writer_config=/tmp/client/target-writer.properties
