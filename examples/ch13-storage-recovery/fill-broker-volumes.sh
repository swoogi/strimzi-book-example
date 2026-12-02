#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab
command -v docker >/dev/null
install -d -m 0700 .state
rm -f -- .state/fill-enospc.ok

echo 'Filling only broker-3 and broker-4 ext4 filesystems with 1MiB writes, then filesystem-block append writes until no available space remains.'
docker exec "$NODE" sh -ceu '
  base=/var/local/strimzi-ch13-storage-recovery/volumes
  for name in broker-3 broker-4; do
    mountpoint=$base/$name
    fillfile=$mountpoint/.ch13-enospc-fill
    source=$(findmnt -n -o SOURCE --mountpoint "$mountpoint")
    test -n "$source"
    block_size=$(stat -f -c %S "$mountpoint")
    case "$block_size" in
      *[!0-9]*|""|0) echo "Invalid filesystem block size: $block_size" >&2; exit 1 ;;
    esac
    before=$(df -B1 --output=size,used,avail "$mountpoint" | tail -n 1 | tr -s " ")
    set +e
    coarse_error=$(dd if=/dev/zero of="$fillfile" bs=1M 2>&1 >/dev/null)
    coarse_status=$?
    set -e
    test "$coarse_status" -ne 0
    printf "%s\n" "$coarse_error" | grep -F "No space left on device"
    set +e
    fine_error=$(dd if=/dev/zero of="$fillfile" bs="$block_size" oflag=append conv=notrunc 2>&1 >/dev/null)
    fine_status=$?
    set -e
    test "$fine_status" -ne 0
    printf "%s\n" "$fine_error" | grep -F "No space left on device"
    after=$(df -B1 --output=size,used,avail "$mountpoint" | tail -n 1 | tr -s " ")
    available=$(df -B1 --output=avail "$mountpoint" | tail -n 1 | tr -d " ")
    if test "$available" != 0; then
      echo "The $name filesystem still has $available available bytes after the block-size write." >&2
      exit 1
    fi
    printf "volume=%s source=%s block_size=%s before=%s after=%s coarse_dd_exit=%s dd_exit=%s errno=ENOSPC\n" \
      "$name" "$source" "$block_size" "$before" "$after" "$coarse_status" "$fine_status"
  done
' 2>&1 | tee .state/fill-enospc.log
printf 'verified\n' > .state/fill-enospc.ok
