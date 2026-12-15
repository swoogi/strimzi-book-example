#!/usr/bin/env bash
set -Eeuo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
bootstrap=commerce-kafka-kafka-bootstrap:9093
observer_config=/tmp/security/observer.properties

case "${1:-}" in
  plugins)
    k exec orders-connect-connect-0 -- java -version
    k exec orders-connect-connect-0 -- curl --max-time 10 -fsS \
      http://localhost:8083/connector-plugins
    printf '\n'
    ;;
  status)
    k get kafkaconnect orders-connect
    k get kafkaconnector orders-source \
      -o jsonpath='{.metadata.generation}{"\t"}{.status.observedGeneration}{"\n"}{.status.conditions}{"\n"}{.status.connectorStatus}{"\n"}'
    ;;
  records)
    [[ "${2:-}" =~ ^[0-9]+$ && "${3:-}" =~ ^[1-9][0-9]*$ ]] || {
      echo 'Usage: bash inspect.sh records OFFSET COUNT' >&2
      exit 1
    }
    echo "Reading commerce.public.orders partition 0 from offset $2, up to $3 records (30s)."
    k exec kafka-client -- /opt/kafka/bin/kafka-console-consumer.sh \
      --bootstrap-server "$bootstrap" \
      --command-config "$observer_config" \
      --topic commerce.public.orders --partition 0 --offset "$2" \
      --max-messages "$3" --timeout-ms 30000 \
      --formatter-property print.key=true --formatter-property print.offset=true
    ;;
  end-offset)
    k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
      --bootstrap-server "$bootstrap" \
      --command-config "$observer_config" \
      --topic commerce.public.orders --time latest
    ;;
  source-offsets)
    k get configmap orders-source-offsets \
      -o jsonpath='{.metadata.resourceVersion}{"\n"}{.data.offsets\.json}{"\n"}'
    ;;
  db-security)
    k exec deployment/orders-db -- psql -U postgres -d commerce -P pager=off -x -c \
      "SELECT rolname, rolcanlogin, rolreplication, rolsuper FROM pg_roles WHERE rolname = 'debezium'; SELECT has_database_privilege('debezium', 'commerce', 'CONNECT') AS can_connect, has_schema_privilege('debezium', 'public', 'USAGE') AS schema_usage, has_table_privilege('debezium', 'public.orders', 'SELECT') AS orders_select; SELECT pubname, puballtables FROM pg_publication WHERE pubname = 'orders_publication'; SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = 'orders_publication';"
    ;;
  slot)
    k exec deployment/orders-db -- psql -U postgres -d commerce -P pager=off -c \
      "SELECT slot_name, active, wal_status, confirmed_flush_lsn, pg_wal_lsn_diff(confirmed_flush_lsn, '0/0')::bigint AS confirmed_flush_bytes, restart_lsn, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint AS retained_wal_bytes FROM pg_replication_slots;"
    ;;
  connector-config)
    k exec orders-connect-connect-0 -- curl --max-time 10 -fsS \
      http://localhost:8083/connectors/orders-source/config | \
      tr ',' '\n' | grep -F '"column.exclude.list"'
    ;;
  *)
    echo 'Usage: bash inspect.sh plugins|status|records OFFSET COUNT|end-offset|source-offsets|db-security|slot|connector-config' >&2
    exit 1
    ;;
esac
