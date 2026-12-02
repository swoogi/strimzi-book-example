#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

label=${1:?Usage: bash record-ca.sh LABEL}
[[ "$label" =~ ^[a-z0-9-]+$ ]] || exit 2
install -d -m 0700 .state
generation=$(k get kafka "$KAFKA_CLUSTER" -o jsonpath='{.metadata.generation}')
bash wait-kafka.sh "$generation" >/dev/null
cert_generation=$(k get secret "$KAFKA_CLUSTER-cluster-ca-cert" -o jsonpath='{.metadata.annotations.strimzi\.io/ca-cert-generation}')
key_generation=$(k get secret "$KAFKA_CLUSTER-cluster-ca" -o jsonpath='{.metadata.annotations.strimzi\.io/ca-key-generation}')
cert_fingerprint=$(k get secret "$KAFKA_CLUSTER-cluster-ca-cert" -o jsonpath='{.data.ca\.crt}' | base64 -d | openssl x509 -noout -fingerprint -sha256 | cut -d= -f2)
key_hash=$(k get secret "$KAFKA_CLUSTER-cluster-ca" -o jsonpath='{.data.ca\.key}' | base64 -d | openssl pkey -pubout -outform DER 2>/dev/null | shasum -a 256 | awk '{print $1}')
printf '%s\t%s\t%s\t%s\n' "$cert_generation" "$key_generation" "$cert_fingerprint" "$key_hash" \
  > ".state/$label-ca.tsv"
k get pods -l "strimzi.io/cluster=$KAFKA_CLUSTER" -o json | jq -r \
  '.items | sort_by(.metadata.name)[] | select(.metadata.deletionTimestamp == null) | [.metadata.name,.metadata.uid] | @tsv' \
  > ".state/$label-ca-pods.tsv"
k exec kafka-client -- sh -c \
  'set -eu; cp /tmp/security/cluster-ca.crt "/tmp/security/$1-ca.crt"; sed "s#cluster-ca.crt#$1-ca.crt#" /tmp/security/observer.properties > "/tmp/security/$1-observer.properties"; chmod 0600 "/tmp/security/$1-ca.crt" "/tmp/security/$1-observer.properties"' \
  sh "$label"
printf 'label=%s cert_generation=%s key_generation=%s cert_fingerprint=%s key_public_hash=%s\n' \
  "$label" "$cert_generation" "$key_generation" "$cert_fingerprint" "$key_hash"
