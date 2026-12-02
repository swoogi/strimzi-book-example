#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

df_triplet() {
  local pod=$1 option=$2 mount_path=$3 output parsed
  if ! output=$(k exec "$pod" -c kafka -- df "$option" "$mount_path"); then
    echo "Failed to read df $option from $pod:$mount_path." >&2
    return 1
  fi
  if ! parsed=$(awk '
    NR == 1 { next }
    NF {
      rows++
      if ($2 !~ /^[0-9]+$/ || $3 !~ /^[0-9]+$/ || $4 !~ /^[0-9]+$/) invalid=1
      value=$2 " " $3 " " $4
    }
    END {
      if (rows != 1 || invalid) exit 1
      print value
    }
  ' <<<"$output"); then
    echo "Unexpected df $option output from $pod:$mount_path" >&2
    printf '%s\n' "$output" >&2
    return 1
  fi
  printf '%s\n' "$parsed"
}

count=$(bash query-value.sh 'count(kubelet_volume_stats_capacity_bytes{namespace="kafka",persistentvolumeclaim=~"data-0-commerce-kafka-brokers-.*"})')
[[ "$count" == 2 ]] || {
  echo "Expected two broker PVC capacity series: $count" >&2
  exit 1
}

echo 'Pod|PVC mapping:'
mapping=$(k get pods -l 'strimzi.io/pool-name=brokers' \
  -o jsonpath='{range .items[*]}{.metadata.name}{"|"}{range .spec.volumes[?(@.name=="data-0")]}{.persistentVolumeClaim.claimName}{end}{"\n"}{end}')
[[ $(printf '%s\n' "$mapping" | grep -c '|data-0-commerce-kafka-brokers-') -eq 2 ]] || {
  echo 'Could not map both broker Pods to their data PVCs.' >&2
  printf '%s\n' "$mapping" >&2
  exit 1
}
printf '%s\n' "$mapping"

while IFS='|' read -r pod pvc; do
  [[ -n "$pod" && -n "$pvc" ]] || continue
  pv=$(k get pvc "$pvc" -o jsonpath='{.spec.volumeName}')
  request=$(k get pvc "$pvc" -o jsonpath='{.spec.resources.requests.storage}')
  status_capacity=$(k get pvc "$pvc" -o jsonpath='{.status.capacity.storage}')
  path=$(kubectl --context "$CONTEXT" get pv "$pv" -o jsonpath='{.spec.local.path}')
  mount_path=$(k get pod "$pod" \
    -o jsonpath='{range .spec.containers[?(@.name=="kafka")].volumeMounts[?(@.name=="data-0")]}{.mountPath}{end}')
  [[ -n "$mount_path" ]] || {
    echo "Could not find the data-0 mount in $pod." >&2
    exit 1
  }
  observed_df=$(mktemp)
  trap 'rm -f "$observed_df"' EXIT
  echo "Waiting up to 180s for $pvc: Prometheus must match one observed df snapshot in all six filesystem values."
  deadline=$((SECONDS + 180))
  while :; do
    df_bytes=$(df_triplet "$pod" -B1 "$mount_path")
    read -r df_capacity df_used df_available <<<"$df_bytes"
    df_inode_values=$(df_triplet "$pod" -Pi "$mount_path")
    read -r df_inodes df_inodes_used df_inodes_free <<<"$df_inode_values"
    metric_capacity=$(bash query-value.sh "kubelet_volume_stats_capacity_bytes{namespace=\"kafka\",persistentvolumeclaim=\"$pvc\"}")
    metric_used=$(bash query-value.sh "kubelet_volume_stats_used_bytes{namespace=\"kafka\",persistentvolumeclaim=\"$pvc\"}")
    metric_available=$(bash query-value.sh "kubelet_volume_stats_available_bytes{namespace=\"kafka\",persistentvolumeclaim=\"$pvc\"}")
    metric_inodes=$(bash query-value.sh "kubelet_volume_stats_inodes{namespace=\"kafka\",persistentvolumeclaim=\"$pvc\"}")
    metric_inodes_used=$(bash query-value.sh "kubelet_volume_stats_inodes_used{namespace=\"kafka\",persistentvolumeclaim=\"$pvc\"}")
    metric_inodes_free=$(bash query-value.sh "kubelet_volume_stats_inodes_free{namespace=\"kafka\",persistentvolumeclaim=\"$pvc\"}")
    sampled_at=$(date -u '+%Y-%m-%dT%H:%M:%SZ')
    printf '%s|%s|%s|%s|%s|%s|%s\n' \
      "$sampled_at" "$df_capacity" "$df_used" "$df_available" \
      "$df_inodes" "$df_inodes_used" "$df_inodes_free" >> "$observed_df"
    printf 'sample=%s pvc=%s df=%s/%s/%s,%s/%s/%s prometheus=%s/%s/%s,%s/%s/%s\n' \
      "$sampled_at" "$pvc" \
      "$df_capacity" "$df_used" "$df_available" \
      "$df_inodes" "$df_inodes_used" "$df_inodes_free" \
      "$metric_capacity" "$metric_used" "$metric_available" \
      "$metric_inodes" "$metric_inodes_used" "$metric_inodes_free"
    matched_df_at=$(awk -F'|' \
      -v mc="$metric_capacity" -v mu="$metric_used" -v ma="$metric_available" \
      -v mi="$metric_inodes" -v miu="$metric_inodes_used" -v mif="$metric_inodes_free" \
      '$2==mc && $3==mu && $4==ma && $5==mi && $6==miu && $7==mif {print $1; exit}' \
      "$observed_df")
    if [[ -n "$matched_df_at" ]]; then
      echo "Prometheus sample matches the df snapshot observed at $matched_df_at for $pvc."
      break
    fi
    if (( SECONDS >= deadline )); then
      echo "Timed out waiting for a Prometheus sample to match an observed df snapshot for $pvc." >&2
      exit 1
    fi
    sleep 5
  done
  printf '%s|%s|%s|%s|%s|%s|%s|%s|%s|%s\n' \
    "$pod" "$pvc" "$pv" "$path" "$request" "$status_capacity" \
    "$metric_capacity" "$metric_used" "$metric_available" "$metric_inodes_free"
  rm -f "$observed_df"
  trap - EXIT
done <<< "$mapping"

echo 'Columns: POD|PVC|PV|LOCAL_PATH|REQUEST|STATUS_CAPACITY|FS_CAPACITY|FS_USED|FS_AVAILABLE|INODES_FREE'
