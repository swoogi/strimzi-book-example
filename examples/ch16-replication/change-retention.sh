#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

expected=${1:-}
[[ "$expected" == 172800000 ]] || { echo 'Usage: bash change-retention.sh 172800000' >&2; exit 1; }
echo 'Changing source orders retention.ms from 86400000 to 172800000.'
k exec kafka-client -- /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server "$source_bootstrap" --command-config "$source_admin_config" \
  --entity-type topics --entity-name orders --alter --add-config retention.ms="$expected"
echo 'Source configuration changed. Wait for MM2 config synchronization before judging the target.'
