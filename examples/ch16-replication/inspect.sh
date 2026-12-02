#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
source "$LAB_DIR/cli.sh"

mode=${1:-}
side=${2:-}
case "$side" in
  source) bootstrap=$source_bootstrap; config=$source_admin_config; topic=orders ;;
  target) bootstrap=$target_bootstrap; config=$target_observer_config; topic=legacy.orders ;;
  '') [[ "$mode" =~ ^(checkpoints|status)$ ]] || { echo 'Specify source or target.' >&2; exit 1; } ;;
  *) echo 'Expected source or target.' >&2; exit 1 ;;
esac

case "$mode" in
  ends)
    echo "End offsets: cluster=$side topic=$topic."
    run_cli /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server "$bootstrap" \
      --command-config "$config" --topic "$topic" --time latest | sort
    ;;
  records)
    echo "Records: cluster=$side topic=$topic (no group commit)."
    for partition in 0 1 2; do
      count=$(run_cli /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server "$bootstrap" \
        --command-config "$config" --topic-partitions "$topic:$partition" --time latest | awk -F: 'END {print $3}')
      [[ "$count" =~ ^[1-9][0-9]*$ ]] || { echo "Partition $partition has no records." >&2; exit 1; }
      run_cli /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server "$bootstrap" \
        --command-config "$config" --topic "$topic" --partition "$partition" \
        --offset earliest --max-messages "$count" --timeout-ms 30000 \
        --formatter-property print.partition=true --formatter-property print.offset=true \
        --formatter-property print.key=true
    done
    ;;
  configs)
    echo "Topic configuration: cluster=$side topic=$topic."
    run_cli /opt/kafka/bin/kafka-configs.sh --bootstrap-server "$bootstrap" \
      --command-config "$config" --entity-type topics --entity-name "$topic" --describe
    ;;
  group)
    echo "Consumer group: cluster=$side group=shipping."
    run_cli /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "$bootstrap" \
      --command-config "$config" --group shipping --describe
    ;;
  checkpoints)
    echo 'Checkpoint records: target cluster topic=legacy.checkpoints.internal.'
    count=$(run_cli /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server "$target_bootstrap" \
      --command-config "$target_observer_config" --topic legacy.checkpoints.internal \
      --time latest | awk -F: 'END {print $3}')
    [[ "$count" =~ ^[1-9][0-9]*$ ]] || { echo 'No checkpoint records found.' >&2; exit 1; }
    run_cli /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server "$target_bootstrap" \
      --command-config "$target_observer_config" --topic legacy.checkpoints.internal \
      --partition 0 --offset earliest --max-messages "$count" --timeout-ms 30000 \
      --formatter org.apache.kafka.connect.mirror.formatters.CheckpointFormatter
    ;;
  status)
    k get kafkamirrormaker2 orders-mirror -o yaml
    ;;
  *) echo 'Usage: bash inspect.sh {ends|records|configs|group} {source|target}, checkpoints, or status' >&2; exit 1 ;;
esac
