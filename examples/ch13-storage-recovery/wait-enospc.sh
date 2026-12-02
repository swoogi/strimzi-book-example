#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab
command -v docker >/dev/null
command -v jq >/dev/null

[[ -f .state/fill-enospc.ok && -f .state/fill-enospc.log ]]
[[ $(cat .state/fill-enospc.ok) == verified ]]
for id in 3 4; do
  volume="broker-$id"
  matching_rows=$(awk -v volume="volume=$volume" '
    $1 == volume && NF == 12 && $2 ~ /^source=\/dev\/loop[0-9]+$/ &&
    $3 ~ /^block_size=[1-9][0-9]*$/ && $7 ~ /^after=[1-9][0-9]*$/ &&
    $9 == "0" && $10 ~ /^coarse_dd_exit=[1-9][0-9]*$/ &&
    $11 ~ /^dd_exit=[1-9][0-9]*$/ && $12 == "errno=ENOSPC" {count++}
    END {print count+0}
  ' .state/fill-enospc.log)
  raw_count=$(grep -Fc "dd: error writing '/var/local/strimzi-ch13-storage-recovery/volumes/$volume/.ch13-enospc-fill': No space left on device" \
    .state/fill-enospc.log || true)
  [[ "$matching_rows" -eq 1 && "$raw_count" -ge 2 ]] || {
    echo "Missing two raw dd ENOSPC errors and a zero-available-space result for $volume." >&2
    exit 1
  }
done

has_mapped_index_fault() {
  local body=$1 marker
  for marker in \
    'java.lang.InternalError: a fault occurred in an unsafe memory access operation' \
    'LogSegment.recover' 'KafkaRaftLog.createLog' 'Fatal error during broker startup'; do
    [[ "$body" == *"$marker"* ]] || return 1
  done
  if [[ "$body" == *'ScopedMemoryAccess.putIntUnaligned'* &&
        "$body" == *'DirectByteBuffer.putInt'* &&
        "$body" == *'OffsetIndex.append'* ]]; then
    return 0
  fi
  [[ "$body" == *'ScopedMemoryAccess.putLongUnaligned'* &&
     "$body" == *'DirectByteBuffer.putLong'* &&
     "$body" == *'TimeIndex.maybeAppend'* ]]
}

available_on_node() {
  local mountpoint=$1
  docker exec "$NODE" sh -ceu '
    mountpoint=$1
    source=$(findmnt -n -o SOURCE --mountpoint "$mountpoint")
    case "$source" in /dev/loop[0-9]*) ;; *) exit 1 ;; esac
    df -B1 --output=avail "$mountpoint" | tail -n 1 | tr -d " "
  ' _ "$mountpoint"
}

echo 'Waiting up to 180s for both filled brokers to report Kafka ENOSPC or the exact mapped-index startup fault.'
deadline=$((SECONDS + 180))
for id in 3 4; do
  pod="commerce-kafka-brokers-$id"
  found=false
  while (( SECONDS < deadline )); do
    pod_json=$(k get pod "$pod" -o json 2>/dev/null || true)
    restarts=$(jq -r '[.status.containerStatuses[]? | select(.name=="kafka") | .restartCount][0] // 0' <<<"$pod_json" 2>/dev/null || true)
    last_reason=$(jq -r '[.status.containerStatuses[]? | select(.name=="kafka") | .lastState.terminated.reason][0] // "none"' <<<"$pod_json" 2>/dev/null || true)
    if [[ "$last_reason" == OOMKilled ]]; then
      echo "Kafka container in $pod was OOMKilled; this is not the expected storage fault." >&2
      exit 1
    fi
    logs=$(k logs "$pod" -c kafka --tail=200 2>&1 || true)
    previous=$(k logs "$pod" -c kafka --previous --tail=200 2>&1 || true)
    if grep -Fq 'No space left on device' <<<"$logs"$'\n'"$previous"; then
      found=true
      printf 'pod=%s restart_count=%s enospc=true\n' "$pod" "${restarts:-unknown}"
      grep -F 'No space left on device' <<<"$logs"$'\n'"$previous" | tail -n 3
      break
    fi
    if [[ "$restarts" =~ ^[1-9][0-9]*$ ]] && \
        { has_mapped_index_fault "$logs" || has_mapped_index_fault "$previous"; }; then
      mountpoint="/var/local/strimzi-ch13-storage-recovery/volumes/broker-$id"
      available=$(available_on_node "$mountpoint")
      [[ "$available" == 0 ]] || {
        echo "The $pod filesystem has $available available bytes, so the mapped-index fault is not accepted." >&2
        exit 1
      }
      found=true
      printf 'pod=%s restart_count=%s full_filesystem=true failure=mapped-index-startup-fault\n' \
        "$pod" "$restarts"
      if has_mapped_index_fault "$logs"; then
        fault_log=$logs
      else
        fault_log=$previous
      fi
      grep -E 'InternalError: a fault|ScopedMemoryAccess\.put(Int|Long)Unaligned|DirectByteBuffer\.put(Int|Long)|OffsetIndex\.append|TimeIndex\.maybeAppend|LogSegment\.recover|KafkaRaftLog\.createLog|Fatal error during broker startup' \
        <<<"$fault_log" | sed -n '1,8p'
      break
    fi
    sleep 3
  done
  [[ "$found" == true ]] || {
    echo "Did not observe Kafka ENOSPC or the exact mapped-index startup fault for $pod." >&2
    exit 1
  }
done
