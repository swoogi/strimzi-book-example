#!/usr/bin/env bash
set -euo pipefail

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

echo 'Detaching only the loop devices recorded for this lab.'
docker exec "$NODE" sh -ceu '
  base=/var/local/strimzi-ch07-metrics-monitoring
  if test ! -d "$base"; then
    echo "No dedicated storage directory found."
    exit 0
  fi
  for name in volume-a volume-b volume-c; do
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
    mapping=$(losetup -j "$image")
    actual=${mapping%%:*}
    test -n "$expected"
    if test -z "$actual" && ! findmnt -n --mountpoint "$mountpoint" >/dev/null 2>&1; then
      printf "%s already detached\n" "$name"
      continue
    fi
    test "$actual" = "$expected"
    if findmnt -n --mountpoint "$mountpoint" >/dev/null 2>&1; then
      source=$(findmnt -n -o SOURCE --mountpoint "$mountpoint")
      test "$source" = "$expected"
      umount "$mountpoint"
    fi
    losetup -d "$expected"
    remaining=$(losetup -j "$image")
    if test -n "$remaining"; then
      echo "Loop device remains attached for $name." >&2
      exit 1
    fi
    printf "%s=%s detached\n" "$name" "$expected"
  done
'
