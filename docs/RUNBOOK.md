# Runbook

Operational procedures for the pipeline. Commands that start with `make` read `.env`; the `cdc`
commands read the same settings from the environment (`make` loads them; in a shell use
`set -a; . ./.env; set +a`). Every procedure says how sure it is: **run** means someone ran it
against a real stack, **designed** means it follows from DESIGN.md and the code but was not run end
to end. Update the label when you have.

Exit codes of `cdc`: 0 ok, 1 unexpected error, 2 usage/config/contract error, 3 gate blocked or
monitor alert or reconcile mismatch, 4 batch state error, 99 empty batch.

## Start and stop

*Run (Phases 1 to 10).*

```bash
make up
```

Starts Postgres, Kafka, Kafka Connect, the Airflow metadata database and Airflow, and waits until all
are healthy. Then, once on a new stack:

```bash
make seed && make register
```

Seed **before** registering, so Debezium's first snapshot has rows to read. Airflow runs a batch every
5 minutes (`cdc_load`), the monitor every 15 (`cdc_monitor`), housekeeping daily.

```bash
make down
```

stops everything and keeps the data. `make reset` also deletes the database and Kafka volumes and
the DuckDB file: do that only to start from nothing (the database and the change numbers restart
together, so the warehouse must go as well).

To stop loading without stopping the stack, pause the DAG; unpause to resume:

```bash
docker compose exec airflow airflow dags pause cdc_load
```

```bash
docker compose exec airflow airflow dags unpause cdc_load
```

DuckDB lets one process write at a time. While `cdc_load` runs, a `cdc query` or `cdc reconcile` may
wait up to 30 seconds for the lock. Pause the DAG before manual work that writes (rebuild).

## Register the connector

*Run.*

```bash
cdc connector register
```

PUTs the config of `debezium/postgres-connector.json` (secrets from the environment) and prints the
status; it exits 1 if the connector is not running. It is idempotent. `cdc connector status` shows
the state, `cdc connector restart` restarts the connector and its tasks (do that when a task is
FAILED; Debezium resumes from its stored offset and any re-sent events are ignored as stale).

## Re-snapshot after lost events

*Designed, not run.* You need this when `start_batch` fails with `OffsetOutOfRangeError`: Kafka's
retention removed events that were never loaded (locally retention is unlimited, so this is a
production problem), or after you dropped the replication slot.

1. Pause `cdc_load`.
2. Stop the connector and drop its slot, so that the next start takes a new snapshot:
   ```bash
   curl -X DELETE "$CONNECT_URL/connectors/$CONNECTOR_NAME"
   ```
   ```bash
   make psql ARGS='-c "SELECT pg_drop_replication_slot($$cdc_slot$$)"'
   ```
3. Point the loader's consumer group at what Kafka still has, so that planning no longer fails
   (offsets of the group `KAFKA_CONSUMER_GROUP`; `kafka-consumer-groups.sh --reset-offsets
   --to-earliest --execute` inside the kafka container, with the loader stopped).
4. `cdc connector register` creates a new slot and snapshots the three tables as `r` events.
   Unchanged rows give `no_change` in the SCD2 step; changed rows get a new version.
5. Unpause `cdc_load`, wait for it to drain, then `cdc reconcile`.

What this cannot repair: rows **deleted** at the source during the gap are not in the new snapshot,
so they stay current in the warehouse. `cdc reconcile` lists them under `extra_in_warehouse`;
remove them with a documented manual statement, or run `cdc rebuild-history --yes` only if the raw
events include the deletes (they do not, if they were the lost ones).

## Schema drift (a column appears at the source)

*Run in Phase 9 with `cdc generate --scenario schema_drift`; the contract v2 step is designed.*

1. The next batch contains the new column, gate G2 blocks it (`cdc batch show --batch-id ...` shows
   `error_message`), the DAG run fails, and **every following run blocks on the same events**
   (offsets are never committed for a blocked batch). That is intended: stop the line.
2. Decide and write it in DECISIONS.md:
   - **Ignore the column:** add `contracts/<entity>/v2.yaml` = v1 plus `ignored_columns: [col]`,
     `contract_version: 2`, `status: active`; set v1 to `deprecated`.
   - **Model it:** add the column to `TableSchema`, `ALTER TABLE` the stg and dimension tables, then
     publish a v2 contract that declares it nullable.
3. `cdc contracts check` must exit 0. Trigger `cdc_load`: the next batch reads the same offsets and
   validates against v2.

## Overriding a gate

*Run.* Only G8 (quarantine rate over the contract's limit) and G9 (mass delete: too many deletes
in a batch) can be downgraded, and only after the cause is confirmed with the owner of the source data. A BLOCKED batch
is final, so the override applies to the **next** batch, which re-reads the same offsets.

```bash
docker compose exec airflow airflow variables set cdc_allow_gates G9
```

Then clear the failed run so that it starts again at `start_batch` (the whole run, not only
`validate`: see D-073), wait for it to commit, and **remove the variable straight away**, because
every run reads it, scheduled or manual:

```bash
docker compose exec airflow airflow variables delete cdc_allow_gates
```

From a shell without Airflow: `cdc run-batch --allow-gates G9`. The gate result is stored with
`overridden: true` in `batch_metadata.gate_results`.

## Unblocking after an invariant failure

*Designed; the rollback itself is covered by the adapter tests.* A failed invariant (P0 to P3) rolls
the publish back and marks the batch BLOCKED, so the warehouse is exactly as before.

1. `cdc batch show --batch-id <id>`: `gate_results` names the invariant, for example
   `P1_customer`: a customer without exactly one current version.
2. Find the cause in code or data. An invariant that fails is a bug, never an override: they cannot
   be overridden.
3. Fix it, then trigger `cdc_load`. A new batch starts from the committed offsets; the blocked
   batch stays as the audit record.
4. If the bug had already written wrong history in **earlier** batches, fix the code and run
   *Rebuild* below.

## Rebuild the history

*Run: in tests (identical to five incremental batches, including deletes, a late customer and a
re-sent event) and once on a live stack of 17 batches (identical tables, see RESULTS.md).* Use it after a logic fix or a contract change that
should apply to history. It replays every COMMITTED batch's raw events with the active contracts.

1. Pause `cdc_load` and wait for any running task to end. The command refuses (exit 4) while a
   batch is STARTED, EXTRACTED, STAGED, AUDITED or PUBLISHED.
2. ```bash
   cdc rebuild-history --yes
   ```
   It prints the summed change counters. The dimensions, the fact and the mart are replaced in one
   publish with the same invariants as a normal batch (except P0, which marks a batch).
3. `cdc reconcile`, then unpause the DAG.

Raw events are never purged (only staging is), so a rebuild is always possible.

## Chaos procedures

*Run: the four scripted below passed in `tests/e2e/test_chaos.py` on 2026-12-09 (times in
RESULTS.md); by hand the steps are the same.* Pause `cdc_load` first so that your manual batches are the
only ones. After each procedure run `cdc reconcile`: every entity must say `"ok": true`, and no
dimension key may have two current versions.

For the recovery time, note the moment the fault is cleared as an ISO time, then later:

```bash
cdc metrics --since-hours 2 --fault-cleared-at 2026-12-09T10:30:00Z --format markdown
```

Recovery time is from that moment to the commit of the first batch that started after it.

**(a) Kafka down during extract.**
1. `cdc batch start` (note the id), `docker compose stop kafka`.
2. `cdc batch extract --batch-id <id>` fails; the batch stays STARTED.
3. `docker compose up -d --wait kafka`; restart the connector if a task failed.
4. `cdc run-batch`: recovery abandons the old batch and a new one reads the same events.

**(b) Kafka Connect down for 5 minutes under traffic.**
1. `cdc generate --duration 400 &`, then `docker compose stop connect`; wait 5 minutes.
2. `docker compose start connect`; wait for `cdc connector status` to show RUNNING (restart if not),
   and note this time as the fault-cleared time.
3. Let the traffic finish, run `cdc run-batch` until it prints an EMPTY batch, `cdc reconcile`.
   Postgres kept the changes in the replication slot meanwhile; watch `cdc monitor` (M5, slot lag).

**(c) Kill Airflow around publish.**
1. Run `start`, `extract`, `validate`, `audit` of a batch inside the container
   (`docker compose exec airflow /opt/cdc-venv/bin/cdc batch ...`), start `publish`, and
   `docker compose kill airflow` a moment later. Where the kill lands is a race: the test records
   whether the batch was left AUDITED, PUBLISHED or COMMITTED.
2. `docker compose up -d --wait airflow`, then `cdc run-batch`: an AUDITED batch is abandoned and
   re-read, a PUBLISHED one has its offsets committed. Nothing is applied twice.

**(d) The offset commit fails once.**
1. Run the batch up to and including `publish`, then `docker compose stop kafka`.
2. `cdc batch commit --batch-id <id>` fails; the batch stays PUBLISHED (its data is visible).
3. `docker compose up -d --wait kafka`, `cdc run-batch`: recovery commits the offsets of the
   published batch first. `events_applied` of that batch does not change.

## BigQuery setup

The pipeline runs on DuckDB by default. To load into BigQuery instead, set `WAREHOUSE_BACKEND=bigquery`.
Nothing here is automatic: you create the project, the account and the key yourself.

### 1. Project, billing and a budget alert

1. In the Google Cloud console create a project (note its **project ID**, not its name).
2. Link a billing account to it. DML (`UPDATE`, `DELETE`, `INSERT`, transactions) does not work in the
   free BigQuery *sandbox*, and this pipeline needs DML, so billing must be on.
3. Create a budget with alerts: Billing → Budgets & alerts → Create budget, scoped to this project, for
   a small amount (for example 5 USD) with alerts at 50%, 90% and 100%. A budget alert only emails
   you, it does not stop spending: check it, and delete the project when you are done.

### 2. Enable the API

```bash
gcloud services enable bigquery.googleapis.com --project <PROJECT_ID>
```

### 3. Service account and key

Create a service account and give it exactly two roles on the project: **BigQuery Data Editor**
(`roles/bigquery.dataEditor`, creates datasets and tables, reads and writes rows) and
**BigQuery Job User** (`roles/bigquery.jobUser`, runs load and query jobs).

```bash
gcloud iam service-accounts create cdc-pipeline --project <PROJECT_ID>
```

```bash
gcloud projects add-iam-policy-binding <PROJECT_ID> --member serviceAccount:cdc-pipeline@<PROJECT_ID>.iam.gserviceaccount.com --role roles/bigquery.dataEditor
```

```bash
gcloud projects add-iam-policy-binding <PROJECT_ID> --member serviceAccount:cdc-pipeline@<PROJECT_ID>.iam.gserviceaccount.com --role roles/bigquery.jobUser
```

```bash
gcloud iam service-accounts keys create credentials/service-account.json --iam-account cdc-pipeline@<PROJECT_ID>.iam.gserviceaccount.com
```

`credentials/` is git-ignored (only `credentials/.gitkeep` is tracked). Never commit or paste the key.
Org policies sometimes forbid key creation; then use `gcloud auth application-default login` instead
and leave `GOOGLE_APPLICATION_CREDENTIALS` unset.

### 4. Environment variables

In `.env` (never in a tracked file):

| Variable | Value |
|---|---|
| `WAREHOUSE_BACKEND` | `bigquery` |
| `BQ_PROJECT` | your project ID |
| `BQ_DATASET` | dataset for the pipeline, default `cdc` (created if missing) |
| `BQ_LOCATION` | dataset location, default `US`; it cannot be changed once the dataset exists |
| `GOOGLE_APPLICATION_CREDENTIALS` | `credentials/service-account.json` (uncomment it in `.env.example`'s copy) |

For Airflow (docker) the key must also be readable inside the container; mount `credentials/` there
yourself, because the compose file does not do that for you.

### 5. Verify that DML works

Run this once. It creates a scratch dataset, proves `UPDATE`/`DELETE` and a transaction work, and
deletes the dataset. A *sandbox* project fails at the first `UPDATE` with an error that says DML needs
billing.

```bash
.venv/bin/python - <<'PY'
import os, uuid
from google.cloud import bigquery
project, location = os.environ["BQ_PROJECT"], os.environ.get("BQ_LOCATION", "US")
client = bigquery.Client(project=project, location=location)
dataset = f"cdc_dml_check_{uuid.uuid4().hex[:6]}"
client.create_dataset(bigquery.Dataset(f"{project}.{dataset}"))
try:
    t = f"`{project}.{dataset}.t`"
    client.query(f"CREATE TABLE {t} (id INT64)").result()
    client.query(f"INSERT INTO {t} VALUES (1), (2)").result()
    client.query(f"UPDATE {t} SET id = id + 10 WHERE TRUE").result()
    client.query(f"BEGIN BEGIN TRANSACTION; DELETE FROM {t} WHERE id = 11; COMMIT TRANSACTION; END;").result()
    print("DML and transactions work:", [r.id for r in client.query(f"SELECT id FROM {t}").result()])
finally:
    client.delete_dataset(f"{project}.{dataset}", delete_contents=True, not_found_ok=True)
PY
```

Expected output: `DML and transactions work: [12]`.

### 6. Create the tables and run

```bash
WAREHOUSE_BACKEND=bigquery cdc init-warehouse
```

Then `cdc run-batch` as usual. In the console you should see the tables (the facts partitioned by day,
clustered), and in *Job history* one load job per staged table and change set, plus one script job per
publish. Open a publish script job to read its *bytes billed*.

### 7. Run the live test suite (optional, creates and deletes a dataset)

```bash
RUN_BQ_TESTS=1 BQ_PROJECT=<PROJECT_ID> .venv/bin/python -m pytest -m bigquery tests/integration/test_adapter_contract.py
```

The tests use a dataset named `cdc_test_<random6>` and delete it afterwards. If a run is killed
midway, delete leftover `cdc_test_*` datasets by hand.

### Limits to know

- **Load jobs:** at most 1,500 per table per day. Each publish loads one temporary table per change set
  and each batch stages into three tables, so run batches every 5 minutes, not faster than every 2.
- **Temporary tables** `_chg_<table>_<batch_id>` are dropped after each publish and expire after one day
  if the process dies before it can drop them.
- **No primary keys:** BigQuery does not enforce them. The invariants P1 and P3 inside the publish
  transaction are what catch duplicates.
- **Cost:** DML scans the partitions and clusters it touches. At this data size the cost is cents; check
  the bytes billed of a publish script rather than guessing.
