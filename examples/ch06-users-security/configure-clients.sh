#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

for user in order-writer delivery-reader; do
  bash wait-user.sh "$user" >/dev/null
done
k exec kafka-client -- sh -c 'umask 077; install -d -m 0700 /tmp/security'
copy_secret_key() {
  local secret=$1 key=$2 destination=$3
  k get secret "$secret" -o "jsonpath={.data.$key}" | \
    k exec -i kafka-client -- sh -c \
      'set -eu; umask 077; base64 -d > "$1"; test -s "$1"; chmod 0600 "$1"' \
      sh "$destination"
}
copy_secret_key commerce-kafka-cluster-ca-cert 'ca\.crt' \
  /tmp/security/cluster-ca.crt
copy_secret_key order-writer 'sasl\.jaas\.config' \
  /tmp/security/writer-jaas
copy_secret_key delivery-reader 'ca\.crt' \
  /tmp/security/clients-ca.crt
copy_secret_key delivery-reader 'user\.crt' \
  /tmp/security/reader.crt
copy_secret_key delivery-reader 'user\.key' \
  /tmp/security/reader.key
k exec -i kafka-client -- sh -c \
  'set -eu; umask 077; cat > /tmp/security/writer.properties' \
  < config/writer.properties
k exec -i kafka-client -- sh -c \
  'set -eu; umask 077; cat > /tmp/security/reader.properties' \
  < config/reader.properties

k exec -i kafka-client -- sh <<'REMOTE'
set -eu
umask 077
cd /tmp/security
cat reader.crt reader.key > reader.pem
chmod 0600 reader.pem
printf 'sasl.jaas.config=%s\n' "$(cat writer-jaas)" >> writer.properties
sed 's#cluster-ca\.crt#clients-ca.crt#' writer.properties \
  > writer-wrong-trust.properties
sed 's/password="[^"]*"/password="deliberately-wrong"/' writer.properties \
  > writer-wrong-password.properties
cp reader.properties reader-producer.properties
cat >> reader-producer.properties <<'CONFIG'
delivery.timeout.ms=10000
max.block.ms=10000
enable.idempotence=false
CONFIG
chmod 0600 ./*
rm -f writer-jaas reader.crt reader.key
REMOTE

echo 'Client TLS, SCRAM, and mTLS files were created inside kafka-client with mode 0600.'
echo 'Credential values and private keys were not printed or written to the host.'
