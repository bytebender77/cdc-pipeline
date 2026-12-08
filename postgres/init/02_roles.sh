#!/usr/bin/env bash
# Roles and publication (docs/DESIGN.md §3). Runs once, on an empty volume, after 01_schema.sql.
# If it fails, the volume is left half built: fix the cause, then `make reset` and `make up`.
set -euo pipefail

: "${SOURCE_DB_PASSWORD:?SOURCE_DB_PASSWORD is required}"
: "${DEBEZIUM_DB_PASSWORD:?DEBEZIUM_DB_PASSWORD is required}"

# The heredoc is quoted: psql, not the shell, substitutes and escapes the passwords.
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    -v app_password="$SOURCE_DB_PASSWORD" \
    -v debezium_password="$DEBEZIUM_DB_PASSWORD" <<'SQL'
-- The application: owns the tables (so it can ALTER them) and may read replication slot state.
CREATE ROLE app LOGIN PASSWORD :'app_password';
ALTER TABLE customers OWNER TO app;
ALTER TABLE products OWNER TO app;
ALTER TABLE orders OWNER TO app;
GRANT pg_monitor TO app;

-- Debezium: may stream the WAL and read the three tables, nothing else.
CREATE ROLE debezium LOGIN REPLICATION PASSWORD :'debezium_password';
GRANT CONNECT ON DATABASE shop TO debezium;
GRANT SELECT ON customers, products, orders TO debezium;

-- Created here by the superuser, so Debezium needs no ownership rights.
CREATE PUBLICATION cdc_publication FOR TABLE customers, products, orders;
SQL
