#!/usr/bin/env bash
set -euo pipefail

quiet() {
  local output_file status
  output_file=$(mktemp)
  if "$@" >"$output_file"; then
    rm -f -- "$output_file"
    return 0
  else
    status=$?
    cat "$output_file" >&2
    rm -f -- "$output_file"
    return "$status"
  fi
}

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
export KIND_EXPERIMENTAL_PROVIDER=docker
delete_kubeconfig=
storage_verified=false

remove_temporary_kubeconfig() {
  [[ -z "$delete_kubeconfig" ]] || rm -f -- "$delete_kubeconfig"
}
trap remove_temporary_kubeconfig EXIT

echo '[1] Checking tools and cleanup targets.'
for tool in docker kind kubectl mktemp cp; do
  command -v "$tool" >/dev/null || {
    echo "Required command not found: $tool" >&2
    exit 1
  }
done
if [[ -L "$KUBECONFIG" || ( -e "$KUBECONFIG" && ! -f "$KUBECONFIG" ) ]]; then
  echo 'Refusing to modify a symlink or non-regular lab .kubeconfig.' >&2
  exit 1
fi
quiet docker info
clusters=$(kind get clusters)
echo "Cleanup target: $CLUSTER, its three recorded loop devices, and $KUBECONFIG."
if printf '%s\n' "$clusters" | grep -Fxq "$CLUSTER"; then
  [[ -f "$KUBECONFIG" ]] || {
    echo 'The lab cluster exists but its kubeconfig is missing; refusing cleanup.' >&2
    exit 1
  }
  require_lab
  echo '[2] Removing workloads so the dedicated filesystems can be unmounted.'
  if kubectl --context "$CONTEXT" get crd kafkatopics.kafka.strimzi.io >/dev/null 2>&1; then
    k delete kafkatopic --all --ignore-not-found --wait=true --timeout=180s
  fi
  if kubectl --context "$CONTEXT" get crd kafkas.kafka.strimzi.io >/dev/null 2>&1; then
    k delete kafka commerce-kafka --ignore-not-found --wait=true --timeout=300s
  fi
  if kubectl --context "$CONTEXT" get crd kafkanodepools.kafka.strimzi.io >/dev/null 2>&1; then
    k delete kafkanodepool --all --ignore-not-found --wait=true --timeout=180s
  fi
  kubectl --context "$CONTEXT" delete namespace monitoring kafka \
    --ignore-not-found --wait=true --timeout=300s
  kubectl --context "$CONTEXT" delete pv ch07-local-a ch07-local-b ch07-local-c \
    --ignore-not-found --wait=true --timeout=180s
  kubectl --context "$CONTEXT" delete storageclass ch07-observable-local \
    --ignore-not-found --wait=true --timeout=180s
  bash cleanup-storage.sh
  storage_verified=true

  echo "[3] Deleting cluster $CLUSTER."
  delete_kubeconfig=$(mktemp)
  cp -- "$KUBECONFIG" "$delete_kubeconfig"
  quiet kind delete cluster --name "$CLUSTER" --kubeconfig "$delete_kubeconfig"
else
  echo '[2] Lab cluster not found; skipping workload and cluster deletion.'
  echo 'The kind node is absent, so recorded loop-device state cannot be inspected.'
fi

clusters=$(kind get clusters)
if printf '%s\n' "$clusters" | grep -Fxq "$CLUSTER"; then
  echo 'Cleanup failed: the lab cluster is still present. The kubeconfig was retained.' >&2
  exit 1
fi
echo '[4] Cluster removal verified; removing the dedicated kubeconfig.'
rm -f -- "$KUBECONFIG"
if [[ "$storage_verified" == true ]]; then
  echo "Cleanup complete: $CLUSTER, its recorded loop devices, and its kubeconfig are absent."
else
  echo "Cleanup complete: $CLUSTER and its kubeconfig are absent; loop-device state was not inspectable."
fi
echo 'Example files, other clusters, unrecorded loop devices, and cached Docker images were not removed.'
printf '\nCopy and run this command in the current terminal:\n'
echo 'unset KUBECONFIG'
