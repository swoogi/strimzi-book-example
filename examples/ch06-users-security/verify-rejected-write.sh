#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

mode=${1:?Usage: bash verify-rejected-write.sh wrong-trust|wrong-password|denied-write}
case "$mode" in
  wrong-trust)
    bootstrap=$SCRAM_BOOTSTRAP
    config=writer-wrong-trust.properties
    data=data/fail-wrong-trust.txt
    expected='SSLHandshakeException|PKIX path building failed|unable to find valid certification path'
    ;;
  wrong-password)
    bootstrap=$SCRAM_BOOTSTRAP
    config=writer-wrong-password.properties
    data=data/fail-wrong-password.txt
    expected='SaslAuthenticationException|Authentication failed|Invalid username or password'
    ;;
  denied-write)
    bootstrap=$MTLS_BOOTSTRAP
    config=reader-producer.properties
    data=data/fail-denied-write.txt
    expected='TopicAuthorizationException|Not authorized to access topics'
    ;;
  *)
    echo 'Usage: bash verify-rejected-write.sh wrong-trust|wrong-password|denied-write' >&2
    exit 2
    ;;
esac
before=$(bash offset.sh)
output_file=$(mktemp "$LAB_DIR/.rejected-write.XXXXXX")
trap 'rm -f -- "$output_file"' EXIT
set +e
k exec -i kafka-client -- /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server "$bootstrap" --topic orders \
  --command-config "/tmp/security/$config" --sync \
  < "$data" >"$output_file" 2>&1
status=$?
set -e
cat "$output_file"
[[ "$status" -ne 0 ]] || {
  echo "The $mode producer unexpectedly returned success." >&2
  exit 1
}
grep -E "$expected" "$output_file" >/dev/null || {
  echo "The $mode producer failed without the expected error class." >&2
  exit 1
}
after=$(bash offset.sh)
[[ "$after" == "$before" ]] || {
  echo "A rejected $mode record changed the end offset: before=$before after=$after" >&2
  exit 1
}
echo "Rejected write verified: mode=$mode exit=$status offset=$before"
