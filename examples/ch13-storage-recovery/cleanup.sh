#!/usr/bin/env bash
set -Eeuo pipefail

quiet() {
  local output_file ch13_exit
  output_file=$(mktemp)
  if "$@" >"$output_file" 2>&1; then
    rm -f -- "$output_file"
    return 0
  else
    ch13_exit=$?
    cat "$output_file" >&2
    rm -f -- "$output_file"
    return "$ch13_exit"
  fi
}

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
export KIND_EXPERIMENTAL_PROVIDER=docker
storage_verified=false

echo '[1] Checking the exact chapter 13 cleanup target.'
for tool in docker kind kubectl mktemp; do
  command -v "$tool" >/dev/null || {
    echo "Required command not found: $tool" >&2
    exit 1
  }
done
[[ ! -L "$KUBECONFIG" && ( ! -e "$KUBECONFIG" || -f "$KUBECONFIG" ) ]] || {
  echo 'Refusing to modify a symlink or non-regular lab .kubeconfig.' >&2
  exit 1
}
quiet docker info
clusters=$(kind get clusters)
echo "Cleanup target: $CLUSTER, its seven recorded filesystems, and $KUBECONFIG."
if printf '%s\n' "$clusters" | grep -Fxq "$CLUSTER"; then
  [[ -f "$KUBECONFIG" ]] || {
    echo 'The lab cluster exists but its dedicated kubeconfig is missing; refusing cleanup.' >&2
    exit 1
  }
  require_lab

  echo '[2] Removing Kafka resources and their six exact PVCs.'
  if kubectl --context "$CONTEXT" get crd kafkatopics.kafka.strimzi.io >/dev/null 2>&1; then
    k delete kafkatopic "$TOPIC" storage-failure-probe \
      --ignore-not-found --wait=true --timeout=180s
  fi
  if kubectl --context "$CONTEXT" get crd kafkas.kafka.strimzi.io >/dev/null 2>&1; then
    k delete kafka "$KAFKA_CLUSTER" --ignore-not-found --wait=true --timeout=300s
  fi
  if kubectl --context "$CONTEXT" get crd kafkanodepools.kafka.strimzi.io >/dev/null 2>&1; then
    k delete kafkanodepool controllers brokers \
      --ignore-not-found --wait=true --timeout=180s
  fi
  k delete pod kafka-client --ignore-not-found --wait=true --timeout=120s
  k delete pvc \
    data-0-commerce-kafka-controllers-0 \
    data-0-commerce-kafka-controllers-1 \
    data-0-commerce-kafka-controllers-2 \
    data-0-commerce-kafka-brokers-3 \
    data-0-commerce-kafka-brokers-4 \
    data-0-commerce-kafka-brokers-5 \
    --ignore-not-found --wait=true --timeout=180s

  echo '[3] Deleting only the chapter PVs and detaching their recorded loop devices.'
  kubectl --context "$CONTEXT" delete pv \
    ch13-controller-0 ch13-controller-1 ch13-controller-2 \
    ch13-broker-3 ch13-broker-4 ch13-broker-5 ch13-broker-3-replacement \
    --ignore-not-found --wait=true --timeout=180s
  kubectl --context "$CONTEXT" delete storageclass ch13-recovery-local \
    --ignore-not-found --wait=true --timeout=180s
  bash cleanup-storage.sh
  storage_verified=true
  quiet kubectl --context "$CONTEXT" delete namespace "$NAMESPACE" \
    --ignore-not-found --wait=true --timeout=300s

  echo "[4] Deleting cluster $CLUSTER."
  quiet kind delete cluster --name "$CLUSTER"
else
  echo '[2] The chapter 13 cluster is absent; no Kubernetes or loop resource can be inspected.'
fi

clusters=$(kind get clusters)
if printf '%s\n' "$clusters" | grep -Fxq "$CLUSTER"; then
  echo 'Cleanup failed: the chapter 13 cluster remains; kubeconfig and state were retained.' >&2
  exit 1
fi
echo '[5] Cluster removal verified; removing only the dedicated kubeconfig and state.'
rm -f -- "$KUBECONFIG"
find .state -mindepth 1 ! -name .gitkeep -type f -delete
if [[ "$storage_verified" == true ]]; then
  echo 'Cleanup complete: the cluster, seven recorded filesystems, kubeconfig, and state are absent.'
else
  echo 'Cleanup complete: the cluster, kubeconfig, and state are absent; loop state was not inspectable.'
fi
echo 'Other clusters, unrecorded loop devices, example files, and cached images were not removed.'
printf '\nCopy and run this command in the current terminal:\n'
echo 'unset KUBECONFIG'
