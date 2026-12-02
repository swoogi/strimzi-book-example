#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

mode=${1:?Usage: bash verify-ca.sh renew|replace BEFORE_LABEL}
label=${2:?Usage: bash verify-ca.sh renew|replace BEFORE_LABEL}
[[ "$mode" == renew || "$mode" == replace ]]
[[ -f ".state/$label-ca.tsv" && -f ".state/$label-ca-pods.tsv" ]]
IFS=$'\t' read -r before_cert_generation before_key_generation before_fingerprint before_key_hash < ".state/$label-ca.tsv"
expected_cert_generation=$((before_cert_generation + 1))
if [[ "$mode" == renew ]]; then
  expected_key_generation=$before_key_generation
  target_secret="$KAFKA_CLUSTER-cluster-ca-cert"
  target_annotation=strimzi.io/force-renew
else
  expected_key_generation=$((before_key_generation + 1))
  target_secret="$KAFKA_CLUSTER-cluster-ca"
  target_annotation=strimzi.io/force-replace
fi

tmp_dir=$(mktemp -d)
trap 'rm -rf -- "$tmp_dir"' EXIT
deadline=$((SECONDS + 900))
while (( SECONDS < deadline )); do
  cert_generation=$(k get secret "$KAFKA_CLUSTER-cluster-ca-cert" -o jsonpath='{.metadata.annotations.strimzi\.io/ca-cert-generation}')
  key_generation=$(k get secret "$KAFKA_CLUSTER-cluster-ca" -o jsonpath='{.metadata.annotations.strimzi\.io/ca-key-generation}')
  marker=$(k get secret "$target_secret" -o json | jq -r --arg annotation "$target_annotation" '.metadata.annotations[$annotation] // ""')
  pods_json=$(k get pods -l "strimzi.io/cluster=$KAFKA_CLUSTER" -o json)
  live_mismatch=$(jq -r \
    --arg c "$expected_cert_generation" --arg key "$expected_key_generation" \
    '[.items[] | select(.metadata.deletionTimestamp == null) | select(.metadata.annotations["strimzi.io/cluster-ca-cert-generation"] != $c or .metadata.annotations["strimzi.io/cluster-ca-key-generation"] != $key)] | length' <<<"$pods_json")
  live_count=$(jq -r '[.items[] | select(.metadata.deletionTimestamp == null)] | length' <<<"$pods_json")
  ready_count=$(jq -r \
    '[.items[] | select(.metadata.deletionTimestamp == null) | select(any(.status.conditions[]?; .type=="Ready" and .status=="True"))] | length' <<<"$pods_json")
  broker_count=$(jq -r --arg pool "$NODE_POOL" \
    '[.items[] | select(.metadata.deletionTimestamp == null and .metadata.labels["strimzi.io/pool-name"]==$pool)] | length' <<<"$pods_json")
  entity_count=$(jq -r \
    '[.items[] | select(.metadata.deletionTimestamp == null and (.metadata.name | startswith("commerce-kafka-entity-operator-")))] | length' <<<"$pods_json")
  podset_json=$(k get strimzipodset "$KAFKA_CLUSTER-$NODE_POOL" -o json)
  podset_mismatch=$(jq -r \
    --arg c "$expected_cert_generation" --arg key "$expected_key_generation" \
    '[.spec.pods[] | select(.metadata.annotations["strimzi.io/cluster-ca-cert-generation"] != $c or .metadata.annotations["strimzi.io/cluster-ca-key-generation"] != $key)] | length' <<<"$podset_json")
  podset_count=$(jq -r '.spec.pods | length' <<<"$podset_json")
  node_secret_mismatch=0
  for pod_id in 0 1 2; do
    node_cert_generation=$(k get secret "$KAFKA_CLUSTER-$NODE_POOL-$pod_id" -o jsonpath='{.metadata.annotations.strimzi\.io/cluster-ca-cert-generation}')
    [[ "$node_cert_generation" == "$expected_cert_generation" ]] || node_secret_mismatch=$((node_secret_mismatch + 1))
  done
  old_ca_count=$(k get secret "$KAFKA_CLUSTER-cluster-ca-cert" -o json | jq -r '[.data | keys[] | select(startswith("ca-") and endswith(".crt"))] | length')
  if [[ "$cert_generation" == "$expected_cert_generation" && "$key_generation" == "$expected_key_generation" && -z "$marker" && "$live_count" -eq 4 && "$ready_count" -eq 4 && "$broker_count" -eq 3 && "$entity_count" -eq 1 && "$podset_count" -eq 3 && "$live_mismatch" -eq 0 && "$podset_mismatch" -eq 0 && "$node_secret_mismatch" -eq 0 && "$old_ca_count" -eq 0 ]]; then
    break
  fi
  sleep 3
done
[[ "$cert_generation" == "$expected_cert_generation" && "$key_generation" == "$expected_key_generation" && -z "$marker" && "$live_count" -eq 4 && "$ready_count" -eq 4 && "$broker_count" -eq 3 && "$entity_count" -eq 1 && "$podset_count" -eq 3 && "$live_mismatch" -eq 0 && "$podset_mismatch" -eq 0 && "$node_secret_mismatch" -eq 0 && "$old_ca_count" -eq 0 ]] || {
  echo "CA transition timed out: C=$cert_generation K=$key_generation live_mismatch=$live_mismatch podset_mismatch=$podset_mismatch ready=$ready_count/$live_count brokers=$broker_count entity=$entity_count podset=$podset_count node_secret_mismatch=$node_secret_mismatch old_ca_count=$old_ca_count marker=$marker" >&2
  exit 1
}

k get secret "$KAFKA_CLUSTER-cluster-ca-cert" -o jsonpath='{.data.ca\.crt}' | base64 -d > "$tmp_dir/ca.crt"
cert_fingerprint=$(openssl x509 -in "$tmp_dir/ca.crt" -noout -fingerprint -sha256 | cut -d= -f2)
key_hash=$(k get secret "$KAFKA_CLUSTER-cluster-ca" -o jsonpath='{.data.ca\.key}' | base64 -d | openssl pkey -pubout -outform DER 2>/dev/null | shasum -a 256 | awk '{print $1}')
[[ "$cert_fingerprint" != "$before_fingerprint" ]]
if [[ "$mode" == renew ]]; then
  [[ "$key_hash" == "$before_key_hash" ]]
else
  [[ "$key_hash" != "$before_key_hash" ]]
fi
for pod_id in 0 1 2; do
  pod_name="$KAFKA_CLUSTER-$NODE_POOL-$pod_id"
  k get secret "$pod_name" -o json | jq -r --arg key "$pod_name.crt" '.data[$key]' | base64 -d > "$tmp_dir/$pod_name.crt"
  openssl verify -CAfile "$tmp_dir/ca.crt" "$tmp_dir/$pod_name.crt" >/dev/null
  issuer=$(openssl x509 -in "$tmp_dir/$pod_name.crt" -noout -issuer)
  printf 'node_certificate=%s %s\n' "$pod_name" "$issuer"
done
old_profile="/tmp/security/$label-observer.properties"
if old_output=$(k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server "$SCRAM_BOOTSTRAP" --command-config "$old_profile" --topic orders 2>&1); then
  old_exit=0
else
  old_exit=$?
fi
if [[ "$mode" == renew ]]; then
  [[ "$old_exit" -eq 0 && "$old_output" == *'orders:'* ]]
  bash topic-state.sh 3 >/dev/null
  trust_result=old-trust-succeeded
else
  [[ "$old_exit" -ne 0 && "$old_output" =~ (SSLHandshakeException|PKIX|certificate) ]] || {
    echo 'Old trust did not fail with a TLS certificate error after key replacement.' >&2
    printf '%s\n' "$old_output" >&2
    exit 1
  }
  trust_result=old-trust-rejected
fi
printf 'mode=%s C=%s K=%s cert_fingerprint=%s key_public_hash=%s live_pods=%s podset_mismatch=0 old_ca_count=0 trust=%s\n' \
  "$mode" "$cert_generation" "$key_generation" "$cert_fingerprint" "$key_hash" "$live_count" "$trust_result"
