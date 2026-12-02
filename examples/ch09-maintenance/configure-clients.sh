#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

for user in order-writer delivery-reader maintenance-observer; do
  bash wait-user.sh "$user"
done
k exec kafka-client -- sh -c 'umask 077; install -d -m 0700 /tmp/security'

copy_secret_key() {
  local secret_name=$1 key_name=$2 destination=$3
  k get secret "$secret_name" -o "jsonpath={.data.$key_name}" | \
    k exec -i kafka-client -- sh -c \
      'set -eu; umask 077; base64 -d > "$1"; test -s "$1"; chmod 0600 "$1"' \
      sh "$destination"
}

copy_secret_key commerce-kafka-cluster-ca-cert 'ca\.crt' /tmp/security/cluster-ca.crt
copy_secret_key order-writer 'sasl\.jaas\.config' /tmp/security/writer-jaas
copy_secret_key maintenance-observer 'sasl\.jaas\.config' /tmp/security/observer-jaas
copy_secret_key delivery-reader 'user\.crt' /tmp/security/reader.crt
copy_secret_key delivery-reader 'user\.key' /tmp/security/reader.key

for profile in writer reader observer; do
  k exec -i kafka-client -- sh -c \
    'set -eu; umask 077; cat > "/tmp/security/$1.properties"; chmod 0600 "/tmp/security/$1.properties"' \
    sh "$profile" < "config/$profile.properties"
done

k exec -i kafka-client -- sh <<'REMOTE'
set -eu
umask 077
cd /tmp/security
cat reader.crt reader.key > reader.pem
printf 'sasl.jaas.config=%s\n' "$(cat writer-jaas)" >> writer.properties
printf 'sasl.jaas.config=%s\n' "$(cat observer-jaas)" >> observer.properties
chmod 0600 ./*
rm -f writer-jaas observer-jaas reader.crt reader.key
REMOTE

echo 'Client trust, SCRAM, and mTLS files are ready inside kafka-client with mode 0600.'
