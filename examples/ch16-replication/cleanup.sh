#!/usr/bin/env bash
set -Eeuo pipefail

quiet() {
  local output status
  if output=$("$@" 2>&1); then return 0; else
    status=$?; printf '%s\n' "$output" >&2; return "$status"
  fi
}

cd "$(dirname "${BASH_SOURCE[0]}")"
export KIND_EXPERIMENTAL_PROVIDER=docker
cluster=strimzi-ch16
export KUBECONFIG="$PWD/.kubeconfig"

echo '[1] Checking required tools and cleanup targets.'
for tool in docker kind; do
  command -v "$tool" >/dev/null || { echo "Required command not found: $tool" >&2; exit 1; }
done
if [[ -L "$KUBECONFIG" || ( -e "$KUBECONFIG" && ! -f "$KUBECONFIG" ) ]]; then
  echo 'Refusing to modify a symlink or non-regular lab .kubeconfig.' >&2
  exit 1
fi
quiet docker info
clusters=$(kind get clusters)
echo "Cleanup target: $cluster, $KUBECONFIG, and generated .state security files."
if printf '%s\n' "$clusters" | grep -Fxq "$cluster"; then
  echo "[2] Deleting cluster $cluster."
  quiet kind delete cluster --name "$cluster" --kubeconfig "$KUBECONFIG"
else
  echo '[2] Lab cluster not found; skipping cluster deletion.'
fi
clusters=$(kind get clusters)
if printf '%s\n' "$clusters" | grep -Fxq "$cluster"; then
  echo 'Cleanup failed: the lab cluster is still present. Kubeconfig and generated security files were retained.' >&2
  exit 1
fi
echo '[3] Cluster removal verified; removing the dedicated kubeconfig and generated credentials.'
rm -f -- "$KUBECONFIG"
rm -rf -- "$PWD/.state"
echo 'Cleanup complete: the lab cluster, kubeconfig, and generated credentials are absent.'
echo 'Example files, other clusters, and cached Docker images were not removed.'
printf '\nCopy and run the following command in your current terminal to clear lab variables:\n'
echo 'unset KUBECONFIG'
