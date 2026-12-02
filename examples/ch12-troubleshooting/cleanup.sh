#!/usr/bin/env bash
set -Eeuo pipefail

quiet() {
  local output_file ch12_exit
  output_file=$(mktemp)
  if "$@" >"$output_file" 2>&1; then
    rm -f -- "$output_file"
    return 0
  else
    ch12_exit=$?
    cat "$output_file" >&2
    rm -f -- "$output_file"
    return "$ch12_exit"
  fi
}

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
export KIND_EXPERIMENTAL_PROVIDER=docker

echo '[1] Checking the exact chapter 12 cleanup target.'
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
if printf '%s\n' "$clusters" | grep -Fxq "$CLUSTER"; then
  [[ -f "$KUBECONFIG" ]] || {
    echo 'The lab cluster exists but its dedicated kubeconfig is missing; refusing cleanup.' >&2
    exit 1
  }
  require_lab
  echo '[2] Deleting only the chapter 12 kind cluster and all data stored in it.'
  quiet kind delete cluster --name "$CLUSTER"
else
  echo '[2] The chapter 12 kind cluster is already absent.'
fi

clusters=$(kind get clusters)
if printf '%s\n' "$clusters" | grep -Fxq "$CLUSTER"; then
  echo 'Cleanup failed: the chapter 12 cluster is still present. The kubeconfig and state were retained.' >&2
  exit 1
fi
echo '[3] Cluster removal verified; removing only the dedicated kubeconfig and runtime state.'
rm -f -- "$KUBECONFIG"
find .state -mindepth 1 ! -name .gitkeep -type f -delete
find .state -mindepth 1 -type d -empty -delete
echo 'Cleanup complete: the chapter 12 cluster, its persistent volumes, kubeconfig, and runtime state are absent.'
echo 'Other clusters and cached container images were not removed.'
printf '\nCopy and run this command in the current terminal:\n'
echo 'unset KUBECONFIG'
