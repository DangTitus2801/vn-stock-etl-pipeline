#!/bin/sh
set -eu

psql -v ON_ERROR_STOP=1 --username "${PGUSER:-$POSTGRES_USER}" \
  -v airflow_pw="$AIRFLOW_DB_PASSWORD" \
  -v metabase_pw="$METABASE_DB_PASSWORD" \
  -v etl_pw="$ETL_WRITER_PASSWORD" \
  -v bi_pw="$BI_READER_PASSWORD" <<'EOSQL'
CREATE ROLE airflow_user WITH LOGIN PASSWORD :'airflow_pw';
CREATE ROLE metabase_user WITH LOGIN PASSWORD :'metabase_pw';
CREATE ROLE etl_writer WITH LOGIN PASSWORD :'etl_pw';
CREATE ROLE bi_reader WITH LOGIN PASSWORD :'bi_pw';

CREATE DATABASE airflow_meta OWNER airflow_user;
CREATE DATABASE metabase_app OWNER metabase_user;
CREATE DATABASE vn_market_dw OWNER etl_writer;
-- Integration tests wipe their warehouse, so they never run against vn_market_dw.
CREATE DATABASE vn_market_dw_test OWNER etl_writer;

\connect vn_market_dw

CREATE SCHEMA IF NOT EXISTS bronze_raw AUTHORIZATION etl_writer;
CREATE SCHEMA IF NOT EXISTS silver_stg AUTHORIZATION etl_writer;
CREATE SCHEMA IF NOT EXISTS snapshots AUTHORIZATION etl_writer;
CREATE SCHEMA IF NOT EXISTS silver_int AUTHORIZATION etl_writer;
CREATE SCHEMA IF NOT EXISTS gold_staging AUTHORIZATION etl_writer;
CREATE SCHEMA IF NOT EXISTS gold_marts AUTHORIZATION etl_writer;

REVOKE CREATE ON SCHEMA public FROM PUBLIC;

GRANT CONNECT ON DATABASE vn_market_dw TO bi_reader;
GRANT USAGE ON SCHEMA gold_marts TO bi_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA gold_marts TO bi_reader;

ALTER DEFAULT PRIVILEGES FOR ROLE etl_writer IN SCHEMA gold_marts
  GRANT SELECT ON TABLES TO bi_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA gold_marts
  GRANT SELECT ON TABLES TO bi_reader;
EOSQL
