#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab
command -v docker >/dev/null || {
  echo 'Required command not found: docker' >&2
  exit 1
}

echo 'Creating seven dedicated 256Mi ext4 filesystems inside the kind node.'
docker exec "$NODE" sh -ceu '
  base=/var/local/strimzi-ch13-storage-recovery
  test ! -e "$base"
  mkdir -p "$base/images" "$base/volumes" "$base/devices"
  for name in controller-0 controller-1 controller-2 broker-3 broker-4 broker-5 broker-3-replacement; do
    image=$base/images/$name.img
    mountpoint=$base/volumes/$name
    mkdir -p "$mountpoint"
    truncate -s 256M "$image"
    device=$(losetup --find --show "$image")
    printf "%s\n" "$device" > "$base/devices/$name"
    mkfs.ext4 -F -m 0 "$device" >/dev/null
    mount "$device" "$mountpoint"
    actual=$(findmnt -n -o SOURCE --target "$mountpoint")
    test "$actual" = "$device"
    printf "volume=%s device=%s bytes=%s\n" \
      "$name" "$device" "$(df -B1 --output=size "$mountpoint" | tail -n 1 | tr -d " ")"
  done
  replacement=$base/volumes/broker-3-replacement
  printf "blank replacement volume\n" > "$replacement/.ch13-blank-volume"
'

k apply -f manifests/storage.yaml
echo 'Six primary static PVs are ready; the blank replacement filesystem is not exposed as a PV.'
