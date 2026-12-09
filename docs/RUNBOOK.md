# Runbook

Operational procedures. Phase 12 completes this file (start/stop, connector registration, re-snapshot,
schema drift, overriding gates, unblocking after an invariant failure, rebuild, chaos procedures).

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
