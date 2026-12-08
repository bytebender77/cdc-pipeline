# cdc-pipeline

Change data capture from PostgreSQL (`customers`, `products`, `orders`) through Debezium and Kafka
into a warehouse (DuckDB locally, BigQuery in production), loaded in bounded write-audit-publish
batches, with SCD Type 2 history, versioned data contracts and quality gates.

**Status:** Phase 2 of 12 built (skeleton and CI; source database and traffic generator). Changes
are not captured yet: Kafka and Debezium are Phase 3.

## Quickstart

Needs Python 3.11.

```bash
make venv
```

```bash
source .venv/bin/activate
```

```bash
make install
```

```bash
make lint typecheck test
```

```bash
cdc config show
```

`cdc` reads settings from environment variables; `.env.example` lists them all. It does not load
`.env` by itself, but the `make` targets below do.

## Source database and traffic

Needs Docker. Copy the example settings, then replace every `change-me` (letters and digits only).
If another Postgres already uses port 5433, also set `SOURCE_DB_PORT=5434`.

```bash
cp .env.example .env
```

```bash
make up
```

```bash
make seed
```

```bash
make generate ARGS="--duration 30 --bad-rate 0.1 --seed 7"
```

Scenarios: `--scenario burst`, `mass_delete`, `schema_drift` or `orphans`. Rows written with a bad
value are listed in `data/generator_manifest.jsonl`. `make psql` opens a SQL shell, `make down`
stops the database, `make reset` also deletes its data, and `make test-e2e` runs the tests that need
the running database.

To run `cdc` directly, load the settings first:

```bash
set -a; . ./.env; set +a
```

## Documents

- [CONTEXT.md](CONTEXT.md): read first
- [docs/DESIGN.md](docs/DESIGN.md): architecture and reasoning
- [docs/INTERFACES.md](docs/INTERFACES.md): exact names, signatures, table DDL, environment variables
- [docs/BUILD_PLAN.md](docs/BUILD_PLAN.md): the 12 build phases
- [DECISIONS.md](DECISIONS.md): decision log
