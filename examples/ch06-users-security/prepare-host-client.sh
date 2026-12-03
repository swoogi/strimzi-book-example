#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

for tool in python3 mktemp; do
  command -v "$tool" >/dev/null || {
    echo "Required command not found: $tool" >&2
    exit 1
  }
done
python3 -c 'import sys; v = sys.version_info; assert v.major == 3 and 8 <= v.minor <= 14, "Python 3.8 through 3.14 is required"'
for path in .host-client-venv .host-client-state; do
  if [[ -e "$path" || -L "$path" ]]; then
    echo "Refusing to replace an existing host client path: $path" >&2
    exit 1
  fi
done

echo '[1] Creating the chapter-owned host Python environment (Python 3.8-3.14).'
umask 077
mkdir -m 700 .host-client-venv
printf '%s\n' 'strimzi-book ch06 managed host client' > .host-client-venv/.ch06-managed
python3 -m venv .host-client-venv
echo '[2] Installing the fixed kafka-python 3.0.2 wheel into that environment.'
.host-client-venv/bin/python -m pip install --disable-pip-version-check --no-cache-dir \
  --require-hashes -r ../ch04-client-listeners/requirements-host-client.txt
echo '[3] Copying only the lab CA certificates and SCRAM passwords into a private host directory.'
.host-client-venv/bin/python host-client.py install-credentials
echo 'Host client ready. Credentials were not printed; .host-client-state is mode 0700.'
echo 'Keep the two listener port-forward terminals running during the host checks.'
