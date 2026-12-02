#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab
command -v docker >/dev/null || {
  echo 'Required command not found: docker' >&2
  exit 1
}

echo 'Creating three dedicated 1Gi ext4 filesystems inside the kind node.'
docker exec "$NODE" sh -ceu '
  base=/var/local/strimzi-ch07-metrics-monitoring
  test ! -e "$base"
  mkdir -p "$base/images" "$base/volumes" "$base/devices"
  for name in volume-a volume-b volume-c; do
    image=$base/images/$name.img
    mountpoint=$base/volumes/$name
    mkdir -p "$mountpoint"
    truncate -s 1G "$image"
    device=$(losetup --find --show "$image")
    printf "%s\n" "$device" > "$base/devices/$name"
    mkfs.ext4 -F -m 0 "$device" >/dev/null
    mount "$device" "$mountpoint"
    actual=$(findmnt -n -o SOURCE --target "$mountpoint")
    test "$actual" = "$device"
    printf "%s %s\n" "$name" "$device"
  done
'

k apply -f manifests/local-storage.yaml
echo 'Dedicated filesystems and static local PVs are ready.'
