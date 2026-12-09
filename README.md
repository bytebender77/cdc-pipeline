# cdc-pipeline

Change data capture from PostgreSQL (`customers`, `products`, `orders`) through Debezium and Kafka
into a warehouse (DuckDB locally, BigQuery in production), loaded in bounded write-audit-publish
batches, with SCD Type 2 history, versioned data contracts and quality gates.

## How it works in five minutes

```
PostgreSQL --WAL--> Debezium --> Kafka --> Airflow (every 5 min) --> warehouse
 (customers,         (Kafka        (one topic       start_batch -> extract -> validate -> audit
  products,           Connect)      per table)      -> publish -> commit offsets -> marts
  orders)                                           DuckDB locally, BigQuery in production
```

- **Capture.** Debezium reads the Postgres write-ahead log and writes one Kafka message per row
  change, including deletes.
- **Bounded batches.** Every 5 minutes the loader plans a fixed range of Kafka offsets and copies it
  into `raw_cdc_events`. Offsets are committed to Kafka only after the batch is published, so a
  crash at any step is repeated, never lost.
- **Write, audit, publish.** Events are checked against versioned YAML **data contracts**; bad ones
  go to `quarantine_events` with the rule they broke, good ones to staging. **Quality gates** block a
  whole batch when something looks wrong (schema drift, too much quarantine, a mass delete,
  numbers that do not add up). Only then are the dimensions and the fact changed, in **one
  transaction** that also checks invariants (one current version per key, no overlapping history)
  and rolls back if any fails.
- **History.** Customers and products are **SCD Type 2**: every change is a new version with
  `valid_from` and `valid_to`. Orders point at the customer and product version that was valid when
  they were placed. Events carry the source's log position (LSN), so a duplicate or re-sent event
  can never rewrite history.
- **Proof.** `cdc reconcile` compares the source database with the warehouse, `cdc rebuild-history`
  rebuilds everything from the raw events, and `cdc metrics` reports latency, throughput and
  quarantine rate from the pipeline's own records. [docs/RESULTS.md](docs/RESULTS.md) holds the
  measured numbers (and says what has not been measured).

**Status:** all 12 phases are built. Run once on one laptop: a 5-minute traffic run with
reconcile, the four failure scenarios, and a rebuild (numbers in docs/RESULTS.md). Not done by
anyone yet: a run against a real BigQuery project (the adapter is unit-tested only, see D-074) and the
scheduled-DAG recovery times.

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

## Check, replay and measure

With the stack up and the DAGs paused (DuckDB allows one writer), after some traffic and batches:

```bash
cdc reconcile
```

One JSON line per entity: source rows, warehouse rows, and any `missing_in_warehouse`,
`extra_in_warehouse` or `mismatched` keys (first 20). Exit 3 on any difference. Keys whose newest
change was quarantined and not yet fixed are skipped and counted, not reported as errors.

```bash
cdc metrics --since-hours 2 --format markdown
```

End-to-end latency (p50, p95, max), batch and sustained throughput, quarantine rate and step
durations, computed from `batch_metadata` and the staging tables. After a failure, add
`--fault-cleared-at <ISO time>` for the recovery time.

```bash
cdc rebuild-history --yes
```

Rebuilds both dimensions, the fact and the mart from the raw events of every committed batch
(refuses while a batch is in flight). With unchanged contracts the result equals the incremental
tables; a test checks that on five batches with deletes, a late customer and a re-sent event.

The failure procedures (stop Kafka, stop Connect, kill Airflow, fail the offset commit) are in
[docs/RUNBOOK.md](docs/RUNBOOK.md) and scripted in `tests/e2e/test_chaos.py` (`make test-e2e`).

## Documents

- [CONTEXT.md](CONTEXT.md): read first
- [docs/DESIGN.md](docs/DESIGN.md): architecture and reasoning
- [docs/INTERFACES.md](docs/INTERFACES.md): exact names, signatures, table DDL, environment variables
- [docs/BUILD_PLAN.md](docs/BUILD_PLAN.md): the 12 build phases
- [docs/RUNBOOK.md](docs/RUNBOOK.md): start/stop, procedures, chaos tests, BigQuery setup
- [docs/RESULTS.md](docs/RESULTS.md): measurements, with the command and date of each
- [DECISIONS.md](DECISIONS.md): decision log
