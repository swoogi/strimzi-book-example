#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab
[[ $# -eq 1 ]] || {
  echo 'Usage: bash query.sh PROMQL' >&2
  exit 2
}

k exec kafka-client -- curl --fail --silent --show-error \
  --connect-timeout 5 --max-time 20 --get \
  "$PROMETHEUS/api/v1/query" --data-urlencode "query=$1"
printf '\n'
