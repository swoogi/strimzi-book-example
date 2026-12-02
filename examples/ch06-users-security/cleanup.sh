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
for spec in '.host-client-venv:strimzi-book ch06 managed host client' \
  '.host-client-state:strimzi-book ch06 managed host credentials'; do
  path=${spec%%:*}
  marker_value=${spec#*:}
  if [[ -e "$path" || -L "$path" ]]; then
    if [[ -L "$path" || ! -d "$path" || ! -f "$path/.ch06-managed" || \
      -L "$path/.ch06-managed" || "$(cat "$path/.ch06-managed")" != "$marker_value" ]]; then
      echo "Refusing to remove an unowned or unsafe host path: $path" >&2
      exit 1
    fi
  fi
done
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
echo '[3] Cluster removal verified; removing the dedicated kubeconfig and host client files.'
rm -f -- "$KUBECONFIG"
rm -rf -- .host-client-venv .host-client-state
echo "Cleanup complete: $CLUSTER, its lab kubeconfig, and chapter-owned host files are absent."
echo 'Example files, other clusters, and cached Docker images were not removed.'
printf '\nCopy and run the following command to clear the lab variable:\n'
echo 'unset KUBECONFIG'
