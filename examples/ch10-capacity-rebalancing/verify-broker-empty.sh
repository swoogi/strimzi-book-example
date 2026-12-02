#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

broker=${1:-}
[[ "$broker" =~ ^[0-9]+$ ]] || {
  echo 'Usage: bash verify-broker-empty.sh BROKER_ID' >&2
  exit 1
}

description=$(mktemp)
trap 'rm -f "$description"' EXIT
k exec kafka-client -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server commerce-kafka-kafka-bootstrap:9092 \
  --describe > "$description"
awk -v broker="$broker" -f "$LAB_DIR/verify-broker-empty.awk" "$description"
