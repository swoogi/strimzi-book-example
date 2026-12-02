#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

mode=${1:-}
case "$mode" in
  wrong-trust) input=data/fail-host-trust.txt ;;
  wrong-hostname) input=data/fail-host-name.txt ;;
  wrong-password) input=data/fail-host-password.txt ;;
  denied-write) input=data/fail-host-acl.txt ;;
  *) echo 'Usage: bash verify-host-rejected-write.sh wrong-trust|wrong-hostname|wrong-password|denied-write' >&2; exit 2 ;;
esac

python=.host-client-venv/bin/python
[[ -x "$python" ]] || { echo 'Run bash prepare-host-client.sh first.' >&2; exit 1; }
"$python" host-client.py metadata
before=$(bash offset.sh)
[[ "$before" == 5 ]] || {
  echo "Unexpected starting offset for a host rejection: expected=5 actual=$before" >&2
  exit 1
}
"$python" host-client.py reject "$mode" "$input"
after=$(bash offset.sh)
[[ "$before" == "$after" ]] || {
  echo "Rejected host write changed the offset: before=$before after=$after" >&2
  exit 1
}
"$python" host-client.py metadata
echo "Host rejection verified: mode=$mode before=$before after=$after."
