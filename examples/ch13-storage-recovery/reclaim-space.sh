#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab
command -v docker >/dev/null

echo 'Removing only the two lab fill files and reporting the recovered space.'
docker exec "$NODE" sh -ceu '
  base=/var/local/strimzi-ch13-storage-recovery/volumes
  for name in broker-3 broker-4; do
    mountpoint=$base/$name
    source=$(findmnt -n -o SOURCE --mountpoint "$mountpoint")
    test -n "$source"
    rm -f -- "$mountpoint/.ch13-enospc-fill"
    sync
    values=$(df -B1 --output=size,used,avail "$mountpoint" | tail -n 1 | tr -s " ")
    printf "volume=%s source=%s after_reclaim=%s\n" "$name" "$source" "$values"
  done
'

bash wait-kafka.sh 600
for id in 3 4; do
  pod="commerce-kafka-brokers-$id"
  restart_count=$(k get pod "$pod" \
    -o jsonpath='{.status.containerStatuses[?(@.name=="kafka")].restartCount}')
  [[ "$restart_count" -ge 1 ]] || {
    echo "Expected Kafka container restart for $pod." >&2
    exit 1
  }
  printf 'pod=%s kafka_restart_count=%s ready=true\n' "$pod" "$restart_count"
done
