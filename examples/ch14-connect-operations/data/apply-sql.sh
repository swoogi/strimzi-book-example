#!/usr/bin/env bash
set -Eeuo pipefail

file=${1:-}
[[ -n "$file" && -f "$file" ]] || { echo 'Usage: bash data/apply-sql.sh SQL_FILE' >&2; exit 1; }
source "$(dirname "${BASH_SOURCE[0]}")/../env.sh"
k exec -i deployment/orders-db -- \
  psql -v ON_ERROR_STOP=1 -U postgres -d commerce < "$file"
