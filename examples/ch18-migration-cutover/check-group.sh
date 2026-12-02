#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
source "$LAB_DIR/cli.sh"

side=${1:-}; expected=${2:-}; activity=${3:-}
case "$side" in
  source) bootstrap=$source_bootstrap; config=$source_admin_config; topic=orders ;;
  target) bootstrap=$target_bootstrap; config=$target_observer_config; topic=legacy.orders ;;
  *) echo 'Expected source or target.' >&2; exit 1 ;;
esac
[[ "$expected" =~ ^[0-9]+$ ]] || { echo 'Expected a non-negative committed offset.' >&2; exit 1; }
[[ "$activity" == active || "$activity" == inactive ]] || { echo 'Expected active or inactive.' >&2; exit 1; }

offsets=$(run_cli /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "$bootstrap" \
  --command-config "$config" --group shipping --describe)
matched=$(printf '%s\n' "$offsets" | awk -v topic="$topic" -v n="$expected" \
  '$1=="shipping" && $2==topic && $3 ~ /^[0-2]$/ && $4==n {count++} END {print count+0}')
[[ "$matched" == 3 ]] || { printf '%s\n' "$offsets" >&2; echo "Expected three $topic commits at $expected." >&2; exit 1; }
members=$(run_cli /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "$bootstrap" \
  --command-config "$config" --group shipping --describe --members)
has_member=false
if printf '%s\n' "$members" | awk '$1=="shipping" && $2!="-" && $2!="" {found=1} END {exit !found}'; then
  has_member=true
fi
if [[ "$activity" == active && "$has_member" != true ]] ||
   [[ "$activity" == inactive && "$has_member" == true ]]; then
  printf '%s\n' "$members" >&2
  echo "Expected group activity=$activity, observed active=$has_member." >&2
  exit 1
fi
printf '%s\n' "$offsets"
printf '%s\n' "$members"
echo "Verified group shipping: cluster=$side committed=$expected activity=$activity."
