#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

k get kafkauser order-writer delivery-reader \
  -o 'custom-columns=NAME:.metadata.name,AUTH:.spec.authentication.type,GEN:.metadata.generation,OBS:.status.observedGeneration,READY:.status.conditions[?(@.type=="Ready")].status'
for user in order-writer delivery-reader; do
  keys=$(k get secret "$user" \
    -o go-template='{{range $key,$value := .data}}{{$key}}{{"\n"}}{{end}}' | sort)
  [[ -n "$keys" ]] || {
    echo "Secret has no data keys: $user" >&2
    exit 1
  }
  echo "Secret data keys for $user (values hidden):"
  printf '%s\n' "$keys"
done
for key in password sasl.jaas.config; do
  k get secret order-writer -o "go-template={{if index .data \"$key\"}}present{{end}}" | grep -Fx present >/dev/null
 done
for key in ca.crt user.crt user.key; do
  k get secret delivery-reader -o "go-template={{if index .data \"$key\"}}present{{end}}" | grep -Fx present >/dev/null
 done
