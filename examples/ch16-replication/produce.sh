#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
source "$LAB_DIR/cli.sh"

batch=${1:-}
case "$batch" in
  initial) before=0; after=2; input=orders-initial.jsonl ;;
  resume) before=2; after=3; input=orders-resume.jsonl ;;
  final) before=3; after=4; input=orders-final.jsonl ;;
  *) echo 'Usage: bash produce.sh initial|resume|final' >&2; exit 1 ;;
esac

current=$(bash "$LAB_DIR/inspect.sh" ends source | awk -F: '/^orders:[0-2]:/{print $3}' | sort -u)
[[ "$current" == "$before" ]] || {
  echo "Expected all source partitions to end at $before before $batch production; observed: ${current:-missing}." >&2
  exit 1
}
echo "Producing $batch order events from data/$input to source orders."
k exec -i kafka-client -- /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server "$source_bootstrap" --command-config "$source_producer_config" \
  --topic orders --sync --reader-property parse.key=true \
  --reader-property key.separator=: < "$LAB_DIR/data/$input"
bash "$LAB_DIR/wait-offsets.sh" source "$after"
