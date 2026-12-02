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

remove_temporary_kubeconfig() {
  [[ -z "$delete_kubeconfig" ]] || rm -f -- "$delete_kubeconfig"
}
trap remove_temporary_kubeconfig EXIT

echo '[1] Checking required tools and cleanup targets.'
for tool in docker kind mktemp cp; do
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
echo "Cleanup target: $CLUSTER and $KUBECONFIG. All data inside this lab cluster will be deleted."
if printf '%s\n' "$clusters" | grep -Fxq "$CLUSTER"; then
  echo "[2] Deleting cluster $CLUSTER."
  delete_kubeconfig=$(mktemp)
  if [[ -f "$KUBECONFIG" ]]; then
    cp -- "$KUBECONFIG" "$delete_kubeconfig"
  fi
  quiet kind delete cluster --name "$CLUSTER" --kubeconfig "$delete_kubeconfig"
else
  echo '[2] Lab cluster not found; skipping cluster deletion.'
fi
clusters=$(kind get clusters)
if printf '%s\n' "$clusters" | grep -Fxq "$CLUSTER"; then
  echo 'Cleanup failed: the lab cluster is still present. The kubeconfig was retained.' >&2
  exit 1
fi
echo '[3] Cluster removal verified; removing the dedicated kubeconfig.'
rm -f -- "$KUBECONFIG"
echo "Cleanup complete: $CLUSTER and its lab kubeconfig are absent."
echo 'Example files, other clusters, and cached Docker images were not removed.'
printf '\nCopy and run the following command to clear the lab variable:\n'
echo 'unset KUBECONFIG'
