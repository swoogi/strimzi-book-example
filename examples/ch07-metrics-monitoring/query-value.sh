#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
[[ $# -eq 1 ]] || {
  echo 'Usage: bash query-value.sh PROMQL' >&2
  exit 2
}
command -v jq >/dev/null || {
  echo 'Required command not found: jq' >&2
  exit 1
}
response=$(bash query.sh "$1")
value=$(jq -er '
  select(.status == "success")
  | select(.data.resultType == "vector")
  | select((.data.result | length) == 1)
  | .data.result[0].value[1]
  | select(test("^-?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]+)?$"))
' <<<"$response") || {
  echo "Expected one finite Prometheus vector sample for: $1" >&2
  jq . <<<"$response" >&2 || printf '%s\n' "$response" >&2
  exit 1
}
printf '%s\n' "$value"
