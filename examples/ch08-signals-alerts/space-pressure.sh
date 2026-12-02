#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

POD=ch08-space-probe
PVC=data-0-commerce-kafka-brokers-0
PROBE=/volume/.ch08-space-probe.bin
PROBE_BYTES=67108864
BASELINE=results/space-baseline.tsv

case "${1:-}" in
  fill)
    [[ ! -e "$BASELINE" && ! -L "$BASELINE" ]] || {
      echo 'The storage baseline already exists; release the probe before retrying.' >&2
      exit 1
    }
    broker_pvc=$(k get pod commerce-kafka-brokers-0 \
      -o jsonpath='{range .spec.volumes[?(@.name=="data-0")]}{.persistentVolumeClaim.claimName}{end}')
    [[ "$broker_pvc" == "$PVC" ]] || {
      echo "Unexpected broker-0 PVC mapping: $broker_pvc" >&2
      exit 1
    }
    k apply -f manifests/space-probe.yaml
    k wait pod/$POD --for=condition=Ready --timeout=180s
    mounted_pvc=$(k get pod "$POD" \
      -o jsonpath='{range .spec.volumes[?(@.name=="broker-data")]}{.persistentVolumeClaim.claimName}{end}')
    [[ "$mounted_pvc" == "$PVC" ]] || {
      echo "The helper Pod mounted an unexpected PVC: $mounted_pvc" >&2
      exit 1
    }
    if ! k exec "$POD" -- sh -ceu 'test ! -e "$1" && test ! -L "$1"' -- "$PROBE"; then
      echo "The lab-owned probe file already exists: $PROBE" >&2
      exit 1
    fi
    mkdir -p results
    capacity=$(bash query-value.sh "kubelet_volume_stats_capacity_bytes{namespace=\"kafka\",persistentvolumeclaim=\"$PVC\"}")
    used=$(bash query-value.sh "kubelet_volume_stats_used_bytes{namespace=\"kafka\",persistentvolumeclaim=\"$PVC\"}")
    available=$(bash query-value.sh "kubelet_volume_stats_available_bytes{namespace=\"kafka\",persistentvolumeclaim=\"$PVC\"}")
    ratio=$(awk -v a="$available" -v c="$capacity" 'BEGIN {printf "%.6f", a/c}')
    awk -v r="$ratio" 'BEGIN {exit !(r > 0.95)}' || {
      echo "Baseline available ratio must be above 0.95; actual=$ratio" >&2
      exit 1
    }
    [[ "$available" -gt $((PROBE_BYTES + 268435456)) ]] || {
      echo "Insufficient safety margin for the bounded probe: available=$available" >&2
      exit 1
    }
    printf '%s|%s|%s|%s\n' "$PVC" "$capacity" "$used" "$available" > "$BASELINE"
    echo "Baseline metric: pvc=$PVC capacity=$capacity used=$used available=$available ratio=$ratio"
    pv=$(k get pvc "$PVC" -o jsonpath='{.spec.volumeName}')
    local_path=$(kubectl --context "$CONTEXT" get pv "$pv" -o jsonpath='{.spec.local.path}')
    [[ "$pv" =~ ^ch08-local-[abc]$ && "$local_path" =~ ^/var/local/strimzi-ch08-signals-alerts/volumes/volume-[abc]$ ]] || {
      echo "Unexpected PV mapping: pv=$pv path=$local_path" >&2; exit 1;
    }
    echo "Mapping: broker=commerce-kafka-brokers-0 pvc=$PVC pv=$pv path=$local_path"
    k exec "$POD" -- df -B1 /volume
    k exec "$POD" -- sh -ceu 'test ! -e "$1" && test ! -L "$1"; dd if=/dev/zero of="$1" bs=1048576 count=64 conv=fsync' -- "$PROBE"
    actual_size=$(k exec "$POD" -- stat -c %s "$PROBE")
    [[ "$actual_size" == "$PROBE_BYTES" ]] || {
      echo "Unexpected probe size: $actual_size" >&2
      exit 1
    }
    allocated_blocks=$(k exec "$POD" -- stat -c %b "$PROBE")
    [[ "$allocated_blocks" =~ ^[0-9]+$ && $((allocated_blocks * 512)) -ge "$PROBE_BYTES" ]] || {
      echo 'Probe allocation is smaller than its logical size.' >&2; exit 1;
    }
    k exec "$POD" -- df -B1 /volume
    echo "Allocated bytes: $((allocated_blocks * 512))"
    echo "Bounded probe created: pvc=$PVC path=$PROBE bytes=$actual_size"
    ;;
  release)
    [[ -f "$BASELINE" && ! -L "$BASELINE" ]] || {
      echo 'The storage baseline is missing or unsafe.' >&2
      exit 1
    }
    mounted_pvc=$(k get pod "$POD" -o jsonpath='{range .spec.volumes[?(@.name=="broker-data")]}{.persistentVolumeClaim.claimName}{end}')
    [[ "$mounted_pvc" == "$PVC" ]] || { echo 'Unexpected helper PVC.' >&2; exit 1; }
    k exec "$POD" -- sh -ceu 'test -f "$1" && test ! -L "$1"' -- "$PROBE"
    actual_size=$(k exec "$POD" -- stat -c %s "$PROBE")
    [[ "$actual_size" == "$PROBE_BYTES" ]] || {
      echo "Refusing to remove a probe with unexpected size: $actual_size" >&2
      exit 1
    }
    k exec "$POD" -- rm -- "$PROBE"
    if ! k exec "$POD" -- sh -ceu 'test ! -e "$1" && test ! -L "$1"' -- "$PROBE"; then
      echo 'The lab-owned probe file remains after removal.' >&2
      exit 1
    fi
    k exec "$POD" -- df -B1 /volume
    k delete pod "$POD" --wait=true --timeout=180s
    echo "Bounded probe removed: pvc=$PVC path=$PROBE bytes=$actual_size"
    ;;
  *)
    echo 'Usage: bash space-pressure.sh {fill|release}' >&2
    exit 2
    ;;
esac
