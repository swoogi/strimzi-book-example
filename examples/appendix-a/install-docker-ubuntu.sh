#!/usr/bin/env bash
set -euo pipefail

[[ $(uname -s) == Linux && -f /etc/os-release ]] || {
  echo 'Run this script in an Ubuntu 24.04 terminal on Linux or WSL2.' >&2; exit 1;
}
. /etc/os-release
[[ $ID == ubuntu && $VERSION_ID == 24.04 ]] || {
  echo 'This script requires Ubuntu 24.04.' >&2; exit 1;
}
[[ $EUID != 0 ]] || { echo 'Run this script as a regular user without sudo.' >&2; exit 1; }
[[ -d /run/systemd/system ]] || {
  echo 'systemd must be running. On WSL2, check your systemd configuration.' >&2; exit 1;
}
if command -v docker >/dev/null 2>&1; then
  echo 'Docker is already installed. Run docker info to check connectivity and permissions.'
  exit 0
fi
# Do not remove or replace an existing container runtime.
for package in docker.io docker-ce docker-ce-cli containerd containerd.io runc podman-docker; do
  status=$(dpkg-query -W -f='${Status}' "$package" 2>/dev/null || true)
  if [[ $status == 'install ok installed' ]]; then
    echo "Existing package found: $package. Check the Docker installation guide for your distribution." >&2
    exit 1
  fi
done
command -v sudo >/dev/null || { echo 'sudo is required.' >&2; exit 1; }
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
trap 'echo "Installation failed. Check the errors above. Some packages may already be installed." >&2' ERR
echo 'Installing Docker Engine, starting the service, and adding the current user to the docker group.'
echo 'For new lab installations only. The docker group grants control over the Docker engine.'
sudo apt-get update
sudo apt-get install -y ca-certificates curl
curl --fail --location --silent --show-error --retry 3 \
  https://get.docker.com -o "$work/get-docker.sh"
sudo sh "$work/get-docker.sh"
sudo systemctl enable --now docker
sudo usermod -aG docker "$(id -un)"
sudo docker version
echo 'Installation complete. Log out and back in. On WSL2, reopen your Ubuntu session.'
echo 'In the new session, verify that docker info works without sudo.'
