#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
command -v docker >/dev/null || {
  echo 'Required command not found: docker' >&2
  exit 1
}

if ! docker inspect "$NODE" >/dev/null 2>&1; then
  echo 'The kind node container is absent; no loop device can be inspected.'
  exit 0
fi

echo 'Detaching only the seven loop devices recorded for this lab.'
docker exec "$NODE" sh -ceu '
  base=/var/local/strimzi-ch13-storage-recovery
  if test ! -d "$base"; then
    echo "No dedicated storage directory found."
    exit 0
  fi
  for name in controller-0 controller-1 controller-2 broker-3 broker-4 broker-5 broker-3-replacement; do
    image=$base/images/$name.img
    mountpoint=$base/volumes/$name
    record=$base/devices/$name
    if test ! -f "$record"; then
      if test -e "$image" || findmnt -n --mountpoint "$mountpoint" >/dev/null 2>&1; then
        echo "Incomplete storage record for $name; refusing broad cleanup." >&2
        exit 1
      fi
      continue
    fi
    expected=$(cat "$record")
    test -n "$expected"
    mapping=$(losetup -j "$image")
    actual=${mapping%%:*}
    if test -z "$actual" && ! findmnt -n --mountpoint "$mountpoint" >/dev/null 2>&1; then
      printf "volume=%s device=%s already-detached\n" "$name" "$expected"
      continue
    fi
    test "$actual" = "$expected"
    if findmnt -n --mountpoint "$mountpoint" >/dev/null 2>&1; then
      source=$(findmnt -n -o SOURCE --mountpoint "$mountpoint")
      test "$source" = "$expected"
      umount "$mountpoint"
    fi
    losetup -d "$expected"
    test -z "$(losetup -j "$image")"
    printf "volume=%s device=%s detached\n" "$name" "$expected"
  done
'
