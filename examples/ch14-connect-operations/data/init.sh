#!/usr/bin/env bash
set -Eeuo pipefail

psql -v ON_ERROR_STOP=1 --username postgres --dbname commerce \
  --set=replication_password="$REPLICATION_PASSWORD" <<'SQL'
CREATE USER debezium WITH REPLICATION LOGIN PASSWORD :'replication_password';
CREATE TABLE public.orders (
  id INTEGER PRIMARY KEY,
  status TEXT NOT NULL,
  amount INTEGER NOT NULL
);
INSERT INTO public.orders VALUES
  (1001, 'CREATED', 12000),
  (1002, 'CREATED', 24000),
  (1003, 'CREATED', 36000);
GRANT CONNECT ON DATABASE commerce TO debezium;
GRANT USAGE ON SCHEMA public TO debezium;
GRANT SELECT ON public.orders TO debezium;
CREATE PUBLICATION orders_publication FOR TABLE public.orders;
SQL
