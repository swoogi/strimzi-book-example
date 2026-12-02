#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
source "$LAB_DIR/cli.sh"

source_topics=$(run_cli /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$source_bootstrap" --command-config "$source_admin_config" --list)
target_topics=$(run_cli /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$target_bootstrap" --command-config "$target_observer_config" --list)
printf 'Source visible topics:\n%s\nTarget visible topics:\n%s\n' "$source_topics" "$target_topics"
! printf '%s\n' "$source_topics" | grep -Fxq 'mm2-offset-syncs.legacy.internal'
printf '%s\n' "$target_topics" | grep -Fxq 'mm2-offset-syncs.legacy.internal'
printf '%s\n' "$target_topics" | grep -Fxq 'legacy.checkpoints.internal'
echo 'Verified offset-syncs and checkpoints topics are on the target cluster.'
