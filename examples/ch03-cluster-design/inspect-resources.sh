#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
export KUBECONFIG="$PWD/.kubeconfig"
context=kind-strimzi-ch03-design
command -v kubectl >/dev/null || { echo 'Required command not found: kubectl' >&2; exit 1; }
[[ -f "$KUBECONFIG" ]] || { echo 'Lab kubeconfig not found. Complete prepare.sh first.' >&2; exit 1; }
k() { kubectl --context "$context" --request-timeout=30s -n kafka "$@"; }
trap 'echo "Inspection failed. Check the lab resources and connection; no resources were changed." >&2' ERR

echo 'Configured pool and Kafka container resources (not measured usage):'
for pool in controllers brokers; do
  printf '\nPool: %s\n' "$pool"
  k get kafkanodepool "$pool" -o jsonpath='declared resources: {.spec.resources}{"\n"}JVM options: {.spec.jvmOptions}{"\n"}'
  k get pods -l "strimzi.io/cluster=commerce-kafka,strimzi.io/pool-name=$pool" \
    -o custom-columns='POD:.metadata.name,REQUESTS:.spec.containers[?(@.name=="kafka")].resources.requests,LIMITS:.spec.containers[?(@.name=="kafka")].resources.limits'
done
