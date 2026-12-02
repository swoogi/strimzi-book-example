#!/usr/bin/env bash
set -euo pipefail

prefix="$HOME/.local/share/strimzi-book"
if [[ ${1:-} == --prefix && $# == 2 && -n $2 ]]; then
  prefix=$2
elif [[ $# != 0 ]]; then
  echo 'Usage: bash install-cli.sh [--prefix INSTALL_PATH]' >&2
  exit 1
fi
case "$prefix" in /*) ;; *) echo 'The installation path must be absolute.' >&2; exit 1 ;; esac
case "$(uname -s)" in
  Darwin) tool_os=darwin ;;
  Linux) tool_os=linux ;;
  *) echo 'Run this script in a macOS or Linux terminal.' >&2; exit 1 ;;
esac
case "$(uname -m)" in
  arm64|aarch64) tool_arch=arm64 ;;
  x86_64) tool_arch=amd64 ;;
  *) echo 'Unsupported CPU architecture.' >&2; exit 1 ;;
esac
for tool in curl install mktemp; do
  command -v "$tool" >/dev/null || { echo "Required command not found: $tool" >&2; exit 1; }
done
if command -v sha256sum >/dev/null 2>&1; then
  sha256=(sha256sum)
elif command -v shasum >/dev/null 2>&1; then
  sha256=(shasum -a 256)
else
  echo 'sha256sum or shasum is required.' >&2
  exit 1
fi
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
trap 'echo "Installation failed. Resolve the errors above and run the script again." >&2' ERR
cd "$work"
fetch() { curl --fail --location --silent --show-error --retry 3 "$1" -o "$2"; }
echo "Installing for $tool_os/$tool_arch into $prefix/bin"
kind_file="kind-${tool_os}-${tool_arch}"
kind_url=https://kind.sigs.k8s.io/dl/v0.33.0
fetch "$kind_url/$kind_file" "$kind_file"
fetch "$kind_url/$kind_file.sha256sum" "$kind_file.sha256sum"
"${sha256[@]}" -c "$kind_file.sha256sum"

kubectl_url="https://dl.k8s.io/release/v1.36.4/bin/$tool_os/$tool_arch"
fetch "$kubectl_url/kubectl" kubectl
fetch "$kubectl_url/kubectl.sha256" kubectl.sha256
printf '%s  kubectl\n' "$(cat kubectl.sha256)" | "${sha256[@]}" -c -

# Install only after all downloads and checksum checks succeed.
mkdir -p "$prefix/bin"
install -m 0755 "$kind_file" "$prefix/bin/kind"
install -m 0755 kubectl "$prefix/bin/kubectl"
# Quote the path as a shell argument compatible with Bash and zsh.
printf 'export PATH=%q:"$PATH"\n' "$prefix/bin" > "$prefix/env.sh"
"$prefix/bin/kind" version
"$prefix/bin/kubectl" version --client
printf '\nInstallation complete. Set PATH in your current terminal:\nsource %q\n' "$prefix/env.sh"
