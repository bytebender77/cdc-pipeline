# cdc-pipeline

Change data capture from PostgreSQL (`customers`, `products`, `orders`) through Debezium and Kafka
into a warehouse (DuckDB locally, BigQuery in production), loaded in bounded write-audit-publish
batches, with SCD Type 2 history, versioned data contracts and quality gates.

**Status:** Phase 11 of 12 built (source database and traffic generator; Debezium and Kafka; event
parsing, data contracts and table definitions; the warehouse adapter on DuckDB; bounded extraction
from Kafka with batch state; validation, audits, the SCD2 and fact transforms, an atomic publish and
the revenue mart; Airflow runs a batch every 5 minutes, with monitoring and housekeeping; a BigQuery
adapter that is unit-tested but not yet run against a real project). The metrics and reconcile tools
and the final documents come in the last phase.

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

## Run the stack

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
stops the stack, `make reset` also deletes its data (and the DuckDB file), and `make test-e2e` runs
the tests that need the running stack.

## Change capture

Seed before registering, so Debezium's first snapshot has rows to read.

```bash
make register
```

```bash
make topics
```

```bash
make consume TOPIC=cdc.public.orders
```

`consume` stops after 5 messages. To keep watching for new changes, use a large limit and stop it
with Ctrl+C:

```bash
make consume TOPIC=cdc.public.orders MAX=100000
```

`make reset` deletes the database, Kafka and warehouse data together; register again
afterwards.

To run `cdc` directly, load the settings first:

```bash
set -a; . ./.env; set +a
```

## Data contracts

One YAML file per version in `contracts/<entity>/`, exactly one of them `status: active`. Check that
versions are compatible and that the warehouse tables can hold them:

```bash
cdc contracts check
```

## Warehouse

Locally the warehouse is one DuckDB file (`DUCKDB_PATH`, default `data/warehouse.duckdb`). Create the
tables, then look at them with read-only SQL, one JSON line per row:

```bash
cdc init-warehouse
```

```bash
cdc query "SELECT table_name FROM information_schema.tables ORDER BY 1"
```

DuckDB lets only one process write to the file, and nobody else can open it meanwhile; `cdc` waits up
to 30 seconds for the lock.

For BigQuery set `WAREHOUSE_BACKEND=bigquery`, `BQ_PROJECT` and a service-account key, as described in
[docs/RUNBOOK.md](docs/RUNBOOK.md#bigquery-setup). Rows are loaded with batch load jobs (never streaming
inserts) and each publish is one multi-statement transaction, so the same atomic publish holds there.

## Batches

With the stack up, seeded and registered, and the settings loaded as above, copy one bounded slice of
Kafka into the warehouse. `batch start` plans the offsets and prints the batch id:

```bash
cdc init-warehouse
```

```bash
ID=$(cdc batch start)
```

```bash
cdc batch extract --batch-id $ID
```

```bash
cdc query "SELECT kafka_topic, count(*) FROM raw_cdc_events GROUP BY 1"
```

```bash
cdc batch show --batch-id $ID
```

Then check the batch against the contracts. Good events go to `stg_*`, bad ones to
`quarantine_events` with the rules they broke:

```bash
cdc batch validate --batch-id $ID
```

```bash
cdc query "SELECT entity, violation_rules, count(*) FROM quarantine_events GROUP BY 1, 2 ORDER BY 1, 2"
```

A batch is **blocked** (exit 3, with an alert) if the source schema drifted, or if too much of one
entity is quarantined (over 5%) or deleted (over 50%) in a batch with at least 20 of its events. Only
the last two can be overridden, with `--allow-gates G8,G9`, and the override is recorded. A blocked
batch is final; the next `batch start` reads the same events again. Set `ALERT_WEBHOOK_URL` to send
alerts to a webhook as well as the log.

Kafka offsets are committed only after a batch is published. A batch that stops before that is
marked `ABANDONED` by the next `batch start`, which reads the same events again.

## Run a whole batch

`cdc run-batch` does every step in one process, from Kafka to the revenue mart, and prints the
batch id. It exits 0 when there is nothing to read.

```bash
cdc run-batch
```

The steps can also be run one at a time: `cdc batch audit`, `cdc batch publish`,
`cdc batch commit`, then `cdc build-marts`.

```bash
cdc query "SELECT * FROM mart_revenue_by_tier_daily ORDER BY 1, 2"
```

## Airflow

`make up` also starts Airflow (http://localhost:8080, no login locally). Create the warehouse once
inside it, then unpause the three DAGs on the page, or from a shell:

```bash
docker compose exec airflow /opt/cdc-venv/bin/cdc init-warehouse
```

```bash
for dag in cdc_load cdc_monitor cdc_housekeeping; do docker compose exec airflow airflow dags unpause $dag; done
```

- `cdc_load` runs a batch every 5 minutes, one task per step. A run with nothing to read shows
  `extract` skipped and still counts as a success. A blocked batch turns `validate` or `audit` red.
- `cdc_monitor` runs the freshness, lag, connector and quarantine checks (M1 to M6) every 15 minutes
  and turns red when one fails.
- `cdc_housekeeping` deletes staging rows of finished batches older than `STAGING_RETENTION_DAYS`.

To let a blocked batch through, set the Airflow Variable `cdc_allow_gates` (for example `G8`), clear
the whole failed run (in the UI, "Clear run"; clearing only `validate` would find the batch already
BLOCKED), then delete the variable. `make dag-check` lists DAG import errors,
`make trigger` starts a `cdc_load` run and `make airflow-logs` shows the container log (`ARGS=-f`
follows it). All tasks share the pool `warehouse_pool`, which has one slot, because DuckDB lets only
one process write; do not run `cdc` on the host against the same file while the DAGs are unpaused.
The warehouse file the DAGs use is `./data/warehouse.duckdb`.

## Documents

- [CONTEXT.md](CONTEXT.md): read first
- [docs/DESIGN.md](docs/DESIGN.md): architecture and reasoning
- [docs/INTERFACES.md](docs/INTERFACES.md): exact names, signatures, table DDL, environment variables
- [docs/BUILD_PLAN.md](docs/BUILD_PLAN.md): the 12 build phases
- [DECISIONS.md](DECISIONS.md): decision log
