#!/usr/bin/env bash
set -Eeuo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
bootstrap=commerce-kafka-kafka-bootstrap:9093
observer_config=/tmp/security/observer.properties

echo 'Reading and checking the complete nine-record CDC range.'
records=$(k exec kafka-client -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server "$bootstrap" \
  --command-config "$observer_config" \
  --topic commerce.public.orders --partition 0 --offset 0 \
  --max-messages 9 --timeout-ms 30000 \
  --formatter-property print.key=true --formatter-property print.offset=true)

count=$(printf '%s\n' "$records" | grep -c '^Offset:')
[[ "$count" == 9 ]] || { echo "Expected 9 records, found $count." >&2; exit 1; }
end_offset=$(k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server "$bootstrap" \
  --command-config "$observer_config" \
  --topic commerce.public.orders --time latest | sed -n 's/.*://p')
[[ "$end_offset" == 9 ]] || {
  echo "Expected topic end offset 9, found ${end_offset:-missing}." >&2
  exit 1
}

check_with_amount() {
  local offset=$1 id=$2 operation=$3 amount=$4
  local prefix
  prefix=$(printf 'Offset:%s\t{"id":%s}\t{"before":null,"after":{"id":%s,"status":"CREATED","amount":%s}' \
    "$offset" "$id" "$id" "$amount")
  line=$(printf '%s\n' "$records" | grep -F "$prefix")
  printf '%s\n' "$line" | grep -Fq "\"op\":\"$operation\"" || {
    echo "Unexpected operation at offset $offset." >&2; exit 1;
  }
  printf '%s\t%s\t%s\t%s\n' "$offset" "$id" "$operation" "$amount"
}

check_without_amount() {
  local offset=$1 id=$2 operation=$3
  local prefix
  prefix=$(printf 'Offset:%s\t{"id":%s}\t{"before":null,"after":{"id":%s,"status":"CREATED"},"source"' \
    "$offset" "$id" "$id")
  line=$(printf '%s\n' "$records" | grep -F "$prefix")
  printf '%s\n' "$line" | grep -Fq "\"op\":\"$operation\"" || {
    echo "Unexpected operation at offset $offset." >&2; exit 1;
  }
  if printf '%s\n' "$line" | grep -Fq '"amount"'; then
    echo "Excluded amount field remains at offset $offset." >&2
    exit 1
  fi
  printf '%s\t%s\t%s\t%s\n' "$offset" "$id" "$operation" excluded
}

printf 'offset\tid\top\tamount\n'
check_with_amount 0 1001 r 12000
check_with_amount 1 1002 r 24000
check_with_amount 2 1003 r 36000
check_with_amount 3 1004 c 48000
check_with_amount 4 1001 u 15000
check_with_amount 5 1005 c 60000
check_without_amount 6 1006 c
check_without_amount 7 1007 c
check_without_amount 8 1008 c

offsets=$(k get configmap orders-source-offsets -o jsonpath='{.data.offsets\.json}')
source_commit=$(printf '%s\n' "$offsets" | tr -d '[:space:]' | sed -n 's/.*"lsn_commit":\([0-9][0-9]*\).*/\1/p')
source_lsn=$(printf '%s\n' "$offsets" | tr -d '[:space:]' | sed -n 's/.*"lsn":\([0-9][0-9]*\).*/\1/p')
slot_commit=$(k exec deployment/orders-db -- psql -U postgres -d commerce -Atc \
  "SELECT pg_wal_lsn_diff(confirmed_flush_lsn, '0/0')::bigint FROM pg_replication_slots WHERE slot_name = 'orders_slot';")
[[ -n "$source_commit" && -n "$source_lsn" ]] || { echo 'Source offsets are incomplete.' >&2; exit 1; }
[[ "$source_commit" == "$slot_commit" ]] || {
  echo "Source commit $source_commit does not match slot confirmed flush $slot_commit." >&2
  exit 1
}
printf 'Source offset lsn=%s, lsn_commit=%s; slot confirmed_flush=%s.\n' \
  "$source_lsn" "$source_commit" "$slot_commit"
echo 'Verified exactly nine CDC records and the stored source-position relationship.'
