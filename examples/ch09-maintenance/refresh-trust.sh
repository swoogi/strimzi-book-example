#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

k get secret "$KAFKA_CLUSTER-cluster-ca-cert" -o jsonpath='{.data.ca\.crt}' | \
  k exec -i kafka-client -- sh -c \
    'set -eu; umask 077; base64 -d > /tmp/security/cluster-ca.crt; test -s /tmp/security/cluster-ca.crt; chmod 0600 /tmp/security/cluster-ca.crt'
bash topic-state.sh 3 >/dev/null
echo 'The kafka-client trust file now contains the current cluster CA.'
