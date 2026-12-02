#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
source "$LAB_DIR/cli.sh"

expect_failure() {
  local label=$1 pattern=$2
  shift 2
  local output status
  set +e
  output=$(run_cli "$@" 2>&1)
  status=$?
  set -e
  printf '%s\n' "$output"
  if [[ "$status" == 0 ]] || ! printf '%s\n' "$output" | grep -Eq "$pattern"; then
    echo "Expected $label failure was not observed (status $status)." >&2
    exit 1
  fi
  echo "Observed expected $label failure (status $status)."
}

expect_failure 'mTLS client authentication' 'SSLHandshakeException|handshake_failure|bad_certificate|certificate_required' \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$source_bootstrap" \
  --command-config /tmp/client/source-no-cert.properties --describe --topic orders
expect_failure 'source topic authorization' 'TopicAuthorizationException|TOPIC_AUTHORIZATION_FAILED' \
  /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server "$source_bootstrap" \
  --command-config "$source_denied_config" --topic orders --partition 0 \
  --offset earliest --max-messages 1 --timeout-ms 5000
k exec kafka-client -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$source_bootstrap" --command-config "$source_admin_config" \
  --describe --topic orders
echo 'Authorized source administrator access still succeeds.'
