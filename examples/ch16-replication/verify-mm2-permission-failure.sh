#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
source "$LAB_DIR/judgements.sh"

echo 'Verifying the deliberately wrong offset-sync ACL failure boundary.'
bash "$LAB_DIR/wait-mm2.sh"
bash "$LAB_DIR/wait-offsets.sh" target 2
status=$(k get kafkamirrormaker2 orders-mirror -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')
[[ "$status" == True ]] || { echo 'MM2 CR is not Ready.' >&2; exit 1; }
pod=$(k get pod -l strimzi.io/name=orders-mirror-mirrormaker2 -o jsonpath='{.items[0].metadata.name}')
logs=$(k logs "$pod" --tail=2000)
printf '%s\n' "$logs" | grep -F 'mm2-offset-syncs.legacy.internal' | grep -E 'TOPIC_AUTHORIZATION_FAILED|TopicAuthorizationException'
printf '%s\n' "$logs" | grep -E 'OffsetSyncWriter.*Failure sending offset sync|Failure sending offset sync'
set +e
group_output=$(k exec kafka-client -- /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server "$target_bootstrap" --command-config "$target_observer_config" \
  --group shipping --describe 2>&1)
group_status=$?
set -e
printf '%s\n' "$group_output"
if ! group_lookup_confirms_missing "$group_status" "$group_output"; then
  echo 'Target group lookup did not confirm the expected missing group.' >&2
  exit 1
fi
echo 'Verified: CR/connectors/tasks are running and data is copied, but'
echo 'offset-sync authorization prevents checkpoint/group synchronization.'
