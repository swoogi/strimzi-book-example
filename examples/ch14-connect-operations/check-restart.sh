#!/usr/bin/env bash
set -Eeuo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

stop() {
  echo "STOP: $1 Do not insert or restart the task; preserve the database and CDC state for investigation." >&2
  exit 1
}

echo 'Checking the saved source offset and PostgreSQL WAL before task restart.'
offsets=$(k get configmap orders-source-offsets -o jsonpath='{.data.offsets\.json}') || \
  stop 'Cannot read the listed Connect source offset.'
[[ -n "$offsets" ]] || stop 'The listed Connect source offset is empty.'

slot_info=$(k exec -i deployment/orders-db -- psql -X -v ON_ERROR_STOP=1 \
  -v "offset_json=$offsets" -U postgres -d commerce -At -F '|' <<'SQL'
WITH source AS (
  SELECT count(*) AS partitions,
         min((entry->'offset'->>'lsn')::numeric) AS source_lsn,
         min((entry->'offset'->>'lsn_commit')::numeric) AS source_commit
  FROM jsonb_array_elements(:'offset_json'::jsonb->'offsets') AS entry
  WHERE entry->'partition' = '{"server":"commerce"}'::jsonb
)
SELECT source.partitions, source.source_lsn, source.source_commit,
       slot.slot_name, slot.active, COALESCE(slot.wal_status, 'unknown'),
       slot.restart_lsn, slot.confirmed_flush_lsn,
       COALESCE(source.source_lsn >= source.source_commit, false),
       COALESCE(('0/0'::pg_lsn + source.source_commit) >= slot.restart_lsn, false),
       COALESCE(('0/0'::pg_lsn + source.source_lsn) >= slot.restart_lsn, false),
       COALESCE(slot.confirmed_flush_lsn <= ('0/0'::pg_lsn + source.source_commit), false),
       COALESCE(('0/0'::pg_lsn + source.source_commit) <= pg_current_wal_lsn(), false),
       COALESCE(('0/0'::pg_lsn + source.source_lsn) <= pg_current_wal_lsn(), false)
FROM source LEFT JOIN pg_replication_slots AS slot
  ON slot.slot_name = 'orders_slot' AND slot.slot_type = 'logical'
 AND slot.database = 'commerce' AND slot.plugin = 'pgoutput';
SQL
) || stop 'Cannot inspect the saved offset and PostgreSQL replication slot.'
IFS='|' read -r partitions source_lsn source_commit slot_name slot_active wal_status \
  restart_lsn confirmed_flush_lsn lsn_after_commit commit_retained lsn_retained flush_not_ahead \
  commit_not_future lsn_not_future <<< "$slot_info"
[[ "$partitions" == 1 && "$source_lsn" =~ ^[0-9]+$ && \
   "$source_commit" =~ ^[0-9]+$ && "$source_lsn" != 0 && \
   "$source_commit" != 0 ]] || \
  stop 'Expected one commerce source partition with valid saved LSN values.'
[[ "$slot_name" == orders_slot && -n "$restart_lsn" && \
   -n "$confirmed_flush_lsn" ]] || \
  stop 'orders_slot is missing, mismatched, or has no restart/confirmed-flush LSN.'
[[ "$slot_active" == f ]] || \
  stop 'orders_slot is active; another session may already be using it.'
[[ "$wal_status" == reserved || "$wal_status" == extended ]] || \
  stop "orders_slot WAL status is $wal_status; required WAL is not safely reserved."
[[ "$lsn_after_commit" == t && "$commit_retained" == t && "$lsn_retained" == t && \
   "$flush_not_ahead" == t && "$commit_not_future" == t && \
   "$lsn_not_future" == t ]] || \
  stop 'The saved source position is outside the slot WAL range or behind confirmed_flush_lsn.'

printf 'Source lsn=%s, lsn_commit=%s; %s active=%s, restart_lsn=%s, confirmed_flush_lsn=%s, wal_status=%s.\n' \
  "$source_lsn" "$source_commit" "$slot_name" "$slot_active" "$restart_lsn" "$confirmed_flush_lsn" "$wal_status"
echo 'Pre-restart position and WAL reservation checks passed. Recheck immediately before restart if the database changes.'
