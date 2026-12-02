#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
export KUBECONFIG="$PWD/.kubeconfig"
context=kind-strimzi-ch02-model
command -v kubectl >/dev/null || { echo 'Required command not found: kubectl' >&2; exit 1; }
[[ -f "$KUBECONFIG" ]] || { echo 'Lab kubeconfig not found. Complete prepare.sh first.' >&2; exit 1; }
k() { kubectl --context "$context" --request-timeout=15s -n kafka "$@"; }
trap 'echo "Owner inspection failed. Check the lab connection and managed resources." >&2' ERR

echo 'Kafka Pod controller reference'
pod=$(k get pods -l 'strimzi.io/cluster=model-kafka,strimzi.io/name=model-kafka-kafka' \
  -o jsonpath='{.items[0].metadata.name}')
[[ -n "$pod" ]] || { echo 'No Kafka Pod found.' >&2; exit 1; }
k get pod "$pod" \
  -o jsonpath='{.metadata.name}{" -> "}{.metadata.ownerReferences[?(@.controller==true)].kind}{"/"}{.metadata.ownerReferences[?(@.controller==true)].name}{"\n"}'

echo 'StrimziPodSet owner reference'
pod_set=$(k get pod "$pod" \
  -o jsonpath='{.metadata.ownerReferences[?(@.controller==true)].name}')
k get strimzipodset "$pod_set" \
  -o jsonpath='{.metadata.name}{" -> "}{range .metadata.ownerReferences[*]}{.kind}{"/"}{.name}{" controller="}{.controller}{end}{"\n"}'

echo 'KafkaNodePool and KafkaTopic connections without ownerReferences'
k get kafkanodepool dual-role \
  -o jsonpath='KafkaNodePool/{.metadata.name}: ownerKinds={.metadata.ownerReferences[*].kind} clusterLabel={.metadata.labels.strimzi\.io/cluster}{"\n"}'
k get kafkatopic orders \
  -o jsonpath='KafkaTopic/{.metadata.name}: ownerKinds={.metadata.ownerReferences[*].kind} clusterLabel={.metadata.labels.strimzi\.io/cluster}{"\n"}'
echo 'Owner inspection complete. Labels and ownerReferences express different relationships.'
