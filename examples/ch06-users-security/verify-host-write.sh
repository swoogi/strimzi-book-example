#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

stage=${1:-}
case "$stage" in
  normal) expected_before=4; input=data/order-host-normal.txt ;;
  recovery) expected_before=5; input=data/order-host-recovery.txt ;;
  *) echo 'Usage: bash verify-host-write.sh normal|recovery' >&2; exit 2 ;;
esac

python=.host-client-venv/bin/python
[[ -x "$python" ]] || { echo 'Run bash prepare-host-client.sh first.' >&2; exit 1; }
before=$(bash offset.sh)
[[ "$before" == "$expected_before" ]] || {
  echo "Unexpected starting offset: expected=$expected_before actual=$before" >&2
  exit 1
}
"$python" host-client.py metadata
"$python" host-client.py produce "$input"
after=$(bash offset.sh)
[[ "$after" == "$((before + 1))" ]] || {
  echo "Host write did not advance the offset once: before=$before after=$after" >&2
  exit 1
}
"$python" host-client.py consume "$input" "$before"
echo "Host $stage verified: before=$before after=$after; independent reader matched the record."
