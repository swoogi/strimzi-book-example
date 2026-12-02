#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab
command -v docker >/dev/null
bash wait-replacement-pending.sh

echo 'Discarding only the released broker-3 lab filesystem after kubelet unmounts it.'
docker exec "$NODE" sh -ceu '
  base=/var/local/strimzi-ch13-storage-recovery
  name=broker-3
  image=$base/images/$name.img
  mountpoint=$base/volumes/$name
  record=$base/devices/$name
  expected=$(cat "$record")
  test "$(losetup -j "$image" | cut -d: -f1)" = "$expected"
  attempts=0
  while test "$(findmnt -rn -S "$expected" | wc -l)" -gt 1; do
    attempts=$((attempts + 1))
    test "$attempts" -lt 60 || {
      echo "Timed out waiting for kubelet to release $expected." >&2
      exit 1
    }
    sleep 2
  done
  refs=$(findmnt -rn -S "$expected" | wc -l)
  test "$refs" -eq 1
  test "$(findmnt -n -o SOURCE --mountpoint "$mountpoint")" = "$expected"
  printf "before_discard volume=%s device=%s refs=%s image=%s\n" \
    "$name" "$expected" "$refs" "$image"
  umount "$mountpoint"
  losetup -d "$expected"
  rm -f -- "$image"
  test -z "$(losetup -j "$image")"
  printf "discarded_volume=%s device=%s image_present=false\n" "$name" "$expected"

  replacement=$base/volumes/broker-3-replacement
  test -f "$replacement/.ch13-blank-volume"
  test "$(find "$replacement" -mindepth 1 -maxdepth 1 | wc -l)" -eq 2
  printf "replacement_path=%s blank_marker=true kafka_data_present=false\n" "$replacement"
'
