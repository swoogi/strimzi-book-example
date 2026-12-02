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

echo '[1] Checking tools and cleanup targets.'
for tool in docker kind mktemp cp python3; do
  command -v "$tool" >/dev/null || { echo "Required command not found: $tool" >&2; exit 1; }
done
if [[ -L "$KUBECONFIG" || ( -e "$KUBECONFIG" && ! -f "$KUBECONFIG" ) ]]; then
  echo 'Refusing to modify a symlink or non-regular lab .kubeconfig.' >&2
  exit 1
fi
if [[ -L "$HOST_CLIENT_DIR" || ( -e "$HOST_CLIENT_DIR" && ! -d "$HOST_CLIENT_DIR" ) ]]; then
  echo 'Refusing to modify a symlink or non-directory host client path.' >&2
  exit 1
fi
if [[ -d "$HOST_CLIENT_DIR" ]]; then
  marker=$(cat "$HOST_CLIENT_DIR/.ch04-managed" 2>/dev/null || true)
  [[ "$marker" == 'strimzi-book ch04 managed host client' ]] || {
    echo 'Refusing to remove a host client directory without the chapter marker.' >&2
    exit 1
  }
fi
quiet docker info
clusters=$(kind get clusters)
echo "Cleanup target: $CLUSTER, $KUBECONFIG, and the chapter-managed Python environment."
if printf '%s\n' "$clusters" | grep -Fxq "$CLUSTER"; then
  echo "[2] Deleting cluster $CLUSTER."
  delete_kubeconfig=$(mktemp)
  if [[ -f "$KUBECONFIG" ]]; then
    cp "$KUBECONFIG" "$delete_kubeconfig"
  fi
  quiet kind delete cluster --name "$CLUSTER" --kubeconfig "$delete_kubeconfig"
else
  echo '[2] Lab cluster not found; skipping cluster deletion.'
fi
clusters=$(kind get clusters)
if printf '%s\n' "$clusters" | grep -Fxq "$CLUSTER"; then
  echo 'Cleanup failed: the lab cluster is still present. Lab files were retained.' >&2
  exit 1
fi

echo '[3] Removing the dedicated kubeconfig and managed Python environment.'
rm -f -- "$KUBECONFIG"
if [[ -d "$HOST_CLIENT_DIR" ]]; then
  HOST_CLIENT_DIR="$HOST_CLIENT_DIR" python3 - <<'PY'
import os
import shutil
from pathlib import Path

path = Path(os.environ["HOST_CLIENT_DIR"])
marker = path / ".ch04-managed"
if marker.read_text(encoding="utf-8").strip() != "strimzi-book ch04 managed host client":
    raise SystemExit("managed host client marker changed")
shutil.rmtree(path)
PY
fi
echo "Cleanup complete: $CLUSTER, its kubeconfig, and the managed client environment are absent."
echo 'Example source files, other clusters, and global package caches were not removed.'
printf '\nCopy and run the following command to clear the lab variable:\n'
echo 'unset KUBECONFIG'
