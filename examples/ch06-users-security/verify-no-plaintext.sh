#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

ports=$(k get service commerce-kafka-kafka-bootstrap \
  -o jsonpath='{range .spec.ports[*]}{.name}{"="}{.port}{"\n"}{end}')
printf '%s\n' "$ports"
printf '%s\n' "$ports" | grep -Fx 'tcp-scram=9093' >/dev/null
printf '%s\n' "$ports" | grep -Fx 'tcp-mtls=9094' >/dev/null
if printf '%s\n' "$ports" | grep -Eq '(^|=)9092$|plain'; then
  echo 'The plaintext client port is still exposed.' >&2
  exit 1
fi
k exec kafka-client -- test -x /opt/kafka/bin/kafka-broker-api-versions.sh
k exec kafka-client -- sh -c 'command -v timeout >/dev/null'
output_file=$(mktemp "$LAB_DIR/.plain-check.XXXXXX")
trap 'rm -f -- "$output_file"' EXIT
set +e
k exec kafka-client -- timeout 12 /opt/kafka/bin/kafka-broker-api-versions.sh \
  --bootstrap-server "$PLAIN_BOOTSTRAP" >"$output_file" 2>&1
status=$?
set -e
cat "$output_file"
[[ "$status" -ne 0 ]] || {
  echo 'Plaintext access unexpectedly succeeded on port 9092.' >&2
  exit 1
}
grep -E 'Connection to node.*could not be established|Bootstrap broker.*disconnected|Could not connect|Connection refused|Timed out waiting|Request METADATA failed' "$output_file" >/dev/null || {
  echo 'The command failed without a recognized plaintext connection error.' >&2
  exit 1
}
echo "Plaintext client access is unavailable: exit=$status"
