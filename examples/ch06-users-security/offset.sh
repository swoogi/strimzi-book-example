#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

output=$(k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server "$MTLS_BOOTSTRAP" \
  --command-config /tmp/security/reader.properties --topic orders)
[[ "$output" =~ ^orders:0:([0-9]+)$ ]] || {
  echo "Unexpected orders offset output: $output" >&2
  exit 1
}
printf '%s\n' "${BASH_REMATCH[1]}"
