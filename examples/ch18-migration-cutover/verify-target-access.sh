#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

shipping_config=${TARGET_SHIPPING_CONFIG:-$target_shipping_config}
writer_config=${TARGET_WRITER_CONFIG:-$target_writer_config}

echo 'Testing target application credentials.'
echo 'This preflight does not change records or consumer-group commits.'
bash "$LAB_DIR/wait-kafka-user.sh" target-shipping
bash "$LAB_DIR/wait-kafka-user.sh" target-writer

set +e
shipping_record=$(k exec kafka-client -- timeout 60 \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server "$target_bootstrap" \
  --consumer.config "$shipping_config" \
  --topic legacy.orders --partition 0 --offset 4 \
  --consumer-property enable.auto.commit=false \
  --max-messages 1 --timeout-ms 30000 \
  --formatter-property print.key=true 2>&1)
shipping_status=$?
set -e
if [[ "$shipping_status" != 0 ]]; then
  printf '%s\n' "$shipping_record" >&2
  echo "Target shipping read preflight failed (status $shipping_status)." >&2
  exit "$shipping_status"
fi
[[ "$shipping_record" == *order-1007* && \
  "$shipping_record" == *event-013* ]] || {
  printf '%s\n' "$shipping_record" >&2
  echo 'Target shipping preflight did not read the expected boundary event.' >&2
  exit 1
}

group_output=$(k exec kafka-client -- \
  /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server "$target_bootstrap" \
  --command-config "$shipping_config" \
  --group shipping --describe)
matched=$(printf '%s\n' "$group_output" | awk \
  '$1=="shipping" && $2=="legacy.orders" && \
   $3 ~ /^[0-2]$/ && $4==4 {count++} END {print count+0}')
[[ "$matched" == 3 ]] || {
  printf '%s\n' "$group_output" >&2
  echo 'Target shipping preflight did not observe three commits at 4.' >&2
  exit 1
}

writer_output=$(k exec kafka-client -- \
  /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server "$target_bootstrap" \
  --command-config "$writer_config" \
  --topic legacy.orders --time latest)
writer_partitions=$(printf '%s\n' "$writer_output" | awk -F: \
  '$1=="legacy.orders" && $2 ~ /^[0-2]$/ && $3==5 {count++}
   END {print count+0}')
[[ "$writer_partitions" == 3 ]] || {
  printf '%s\n' "$writer_output" >&2
  echo 'Target writer preflight did not read all target end offsets.' >&2
  exit 1
}

acl_path='{range .spec.authorization.acls[*]}'
acl_path+='{.resource.type}{"|"}{.resource.name}{"|"}'
acl_path+='{.resource.patternType}{"|"}{.operations}{"\n"}{end}'
writer_acls=$(k get kafkauser target-writer -o "jsonpath=$acl_path")
printf '%s\n' "$writer_acls" | grep -E \
  '^topic\|legacy\.orders\|literal\|\[[^]]*Write' >/dev/null || {
  printf '%s\n' "$writer_acls" >&2
  echo 'Target writer exact-topic Write ACL is missing.' >&2
  exit 1
}

bash "$LAB_DIR/check-group.sh" target 4 inactive >/dev/null
echo 'TARGET_ACCESS_PREFLIGHT shipping_read=event-013'
echo '  shipping_group=commit4_inactive writer_metadata=success'
echo 'TARGET_WRITE_PREFLIGHT acl=exact_topic_write_reconciled'
echo '  actual_write=not_attempted'
