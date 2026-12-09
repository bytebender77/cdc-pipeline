# DECISIONS

Format: `D-NNN · date · decision` — why — alternatives considered. Newest at the bottom.
Every deviation from docs/INTERFACES.md or docs/DESIGN.md gets an entry before the code changes.

- **D-001 · 2026-12-09 · Airflow 3.0.6, `airflow standalone`, LocalExecutor, Postgres metadata DB.**
  Airflow 2 reached end of life in April 2026. Alternatives: Airflow 2.10 (EOL), full multi-service
  Airflow compose (heavier).
- **D-002 · 2026-12-09 · DAG tasks are `BashOperator` calls to the `cdc` CLI in `/opt/cdc-venv`.**
  Isolates our pinned dependencies from Airflow's constraints; pipeline runs and tests without
  Airflow. Alternative: TaskFlow `@task` importing the package.
- **D-003 · 2026-12-09 · Debezium JSON without schemas, `decimal.handling.mode=string`.**
  Contracts provide types; no Schema Registry to run. Alternative: Avro + Schema Registry.
- **D-004 · 2026-12-09 · SCD2 and fact changes computed in pure Python; warehouse does delete+insert by key in one transaction.**
  Unit-testable, identical on DuckDB and BigQuery, batches are bounded. Alternative: SQL `MERGE`.
- **D-005 · 2026-12-09 · Deletes create a deletion version (`is_deleted = true`).**
  Keeps delete time and LSN. Alternative: only close the current version.
- **D-006 · 2026-12-09 · Event time = `source.ts_ms` for c/u/d, `updated_at` for snapshot `r`; first snapshot version valid from 1970-01-01.**
  Commit time is monotonic with LSN; snapshot rows have unknown start. Alternative: `updated_at` everywhere.
- **D-007 · 2026-12-09 · Events with LSN ≤ the key's last applied LSN are skipped as stale; no mid-history rewrites.**
  Per-key order is guaranteed by Kafka partitioning; corrections use `cdc rebuild-history`.
- **D-008 · 2026-12-09 · `fact_orders` = one row per order (current state) with point-in-time sks resolved at `order_placed_at`, re-resolved every publish.**
  Self-heals late-arriving and out-of-order dimensions. Revenue = paid + shipped.
- **D-009 · 2026-12-09 · Source tables have no FKs or CHECKs.**
  Lets the generator inject bad data and orphans; contracts are the enforcement point.
- **D-010 · 2026-12-09 · Schema drift BLOCKs; resolved by a contract v2 (`ignored_columns` or a manual migration).**
  Automatic DDL evolution is out of scope.
- **D-011 · 2026-12-09 · Batch every 5 minutes, ≤ 5,000 events per partition, 3 partitions per topic.**
  Keeps BigQuery load jobs (1,500/table/day) well inside quota.
- **D-012 · 2026-12-09 · Any BLOCK blocks the whole batch; only G8/G9 are overridable (Airflow Variable `cdc_allow_gates`).**
  Simple and safe; head-of-line blocking forces a decision.
- **D-013 · 2026-12-09 · No enforced primary keys in either warehouse; uniqueness checked by audits and in-transaction invariants.**
  BigQuery cannot enforce them; DuckDB 1.1 rejects delete-then-reinsert of a key in one transaction.
- **D-014 · 2026-12-09 · BigQuery: billing-enabled project with budget alert; live tests opt-in (`RUN_BQ_TESTS=1`).**
  The sandbox may not support DML — verify in Phase 11.
- **D-015 · 2026-12-09 · Alerts = JSON log lines + optional webhook; no Prometheus/Grafana.**
  Scope. Discussed in DESIGN §18.
- **D-016 · 2026-12-09 · Project gets its own git repository (`git init` in the project folder, Phase 1).**
  The folder currently sits inside a repository rooted at the Desktop.
- **D-017 · 2026-12-09 · Version pins as listed in CONTEXT.md; Phase 1 verifies they install.**
  Any substitution is logged here.
- **D-018 · 2026-12-09 · Python 3.11 comes from a uv-managed interpreter on the dev machine; `make venv` falls back to `uv python find 3.11` when `python3.11` is not on PATH.**
  No system Python 3.11 was installed. Alternative: install one with Homebrew.
- **D-019 · 2026-12-09 · Only direct dependencies are pinned (`requirements*.txt`, `setuptools==75.6.0`); transitive ones float.**
  Matches INTERFACES. Risk: a new transitive release can change CI. Alternative: a lock/constraints file.
- **D-020 · 2026-12-09 · `pyproject.toml` declares no `dependencies`.** `requirements.txt` is the single list
  (the Airflow image installs the package with `--no-deps`).
- **D-021 · 2026-12-09 · An empty environment variable means "unset"; numeric settings have range checks.**
  `.env` files often contain `NAME=`. `masked()` also hides `ALERT_WEBHOOK_URL` (it embeds a token).
  Known gap: `repr(Settings)` still shows it, because INTERFACES §4.1 only marks the passwords `repr=False`.
- **D-022 · 2026-12-09 · `ValidationResult.primary_key_value` uses a fixed entity → primary-key map in `types.py`.**
  INTERFACES gives the property no other source for the column name.
- **D-023 · 2026-12-09 · Time helpers and `new_batch_id` raise `ValueError` on a naive (or wrongly aware) datetime.**
  Silently assuming local time would corrupt SCD2 intervals.
- **D-024 · 2026-12-09 · `cdc` with no command, or a usage error, returns exit code 2.**
- **D-025 · 2026-12-09 · All pinned versions verified; no substitutions (closes D-017).**
  Python 3.11 on macOS arm64: every pin installs from wheels, `pip check` clean. Linux x86_64: wheels
  resolve (not executed). Linux arm64, inside `apache/airflow:3.0.6-python3.11`: Airflow 3.0.6,
  providers-standard 1.6.0, `from airflow.sdk import DAG`, `BashOperator(skip_on_exit_code=...)`,
  `db migrate`, pool creation, requirements in an isolated venv, lint/mypy/pytest all work.
  `quay.io/debezium/connect:2.7.3.Final` starts against `apache/kafka:3.8.0` and loads
  PostgresConnector 2.7.3.Final (its Connect runtime is Kafka 3.7.0). `postgres:16.4` runs.
  Not verified yet: a connector actually reading from Postgres (Phase 3), the CI workflow on GitHub.
- **D-026 · 2026-12-09 · The `Makefile` loads `.env` for targets that run the pipeline (from Phase 2). Approved by the project owner.**
  `cdc` still reads only environment variables. The recipe's shell sources the file
  (`set -a; . ./.env; set +a`) instead of `include .env`, because make would expand `$` inside values.
  `lint`, `typecheck` and `test` do not load it, so tests never depend on local settings. Running `cdc`
  directly needs the same `set -a` line first. Alternative: `cdc` loading `.env` itself.
- **D-027 · 2026-12-09 · Compose publishes Postgres on `127.0.0.1` only, on host port `SOURCE_DB_PORT` (default 5433).**
  One variable moves both the container and the client. Needed on the dev machine, where a
  system-installed PostgreSQL already listens on 5433 (use 5434). The healthcheck checks TCP,
  because during the init scripts Postgres answers on its Unix socket only.
- **D-028 · 2026-12-09 · `run_traffic` runs until `duration_seconds` have passed and sleeps the rest of each `1/rate` slot.**
  Sleeping the full `1/rate` on top of the database time drifted (30 s at 5/s gave 137 operations).
  Measured afterwards on the dev machine: 20 s at 5/s gave 97 operations; `burst` (target 50/s for
  10 s) gave 408, because one single-threaded operation takes longer than the 20 ms slot. The count
  of operations can differ between runs with the same seed. Alternative: a fixed operation count.
- **D-029 · 2026-12-09 · Generator behaviour where the plan was silent.**
  Manifest `op` is the Debezium letter (`c`/`u`) and `pk` an integer; a line is written after its
  transaction commits. Deletes are never corrupted. `insert_order` with no customer or product
  inserts one first. Scenario counters in the summary are `mass_delete_order` and
  `schema_drift_update`. Repeated price updates stay within the contract range (0.01 to 100000).
- **D-030 · 2026-12-09 · `generator/seed.py` also holds the row builders and `insert_row` that traffic reuses; `traffic.py` exceeds the 250-line aim.**
  Splitting it would add a module that the INTERFACES file tree does not list.
- **D-031 · 2026-12-09 · Known limitation: a bad row stays bad until a later operation overwrites the bad column.**
  Only `future_updated_at` repairs itself (the trigger). A later good update of such a row can be
  quarantined without a new manifest line, so from Phase 7 on, quarantined events may outnumber
  manifest lines. Compare by distinct keys.
- **D-032 · 2026-12-09 · `make reset` deletes only the Postgres volume.**
  A new database restarts its LSNs, so once a warehouse exists (Phase 6) its file must be reset
  with it, or new events would be skipped as stale (D-007). To be handled in that phase.
- **D-033 · 2026-12-09 · Kafka data is on a named volume `kafka_data`.**
  Topics, connector offsets and consumer offsets live in Kafka; without it `make down` would lose
  them and the next register would snapshot again. Checked: after `make down` / `make up` the
  connector resumed with no new snapshot and no new messages. `make reset` deletes it.
- **D-034 · 2026-12-09 · Kafka's host port is published on `127.0.0.1` and `[::1]`; Connect's on `127.0.0.1`.**
  `localhost` resolves to `::1` first, and the Kafka client logs a failure per connection when only
  IPv4 listens. Connect's REST API has no authentication and returns the database password.
- **D-035 · 2026-12-09 · `register_connector` in `connector.py` (not in INTERFACES §4.24) holds the register logic.**
  It retries for 60 s while Connect does not answer (no HTTP reply, or 409 while rebalancing; a
  reset connection counts, because Docker's port proxy resets rather than refuses), then waits for
  the connector and task to settle. `cdc connector register` exits 1 if they are not RUNNING. The
  PUT reply echoes the password, so it is never printed.
- **D-036 · 2026-12-09 · An empty variable is "missing" when rendering the connector template.**
  Consistent with D-021; otherwise Connect would be given an empty password.
- **D-037 · 2026-12-09 · `make consume` takes `MAX` (default 5) and `ARGS`.**
  The plan fixes `--max-messages 5` from the beginning, but its manual check expects to see a new
  `u` event, which five snapshot messages never reach. The default is unchanged.
- **D-038 · 2026-12-09 · The e2e column check ignores `loyalty_points`.**
  `generate --scenario schema_drift` adds it for good, which would fail the Phase 2 test.
- **D-039 · 2026-12-09 · The `Row` alias (`dict[str, Any]`, INTERFACES conventions) is defined in `types.py`.**
- **D-040 · 2026-12-09 · Values a warehouse column cannot hold are rejected before staging.**
  Integers outside 64 bits and decimals that are not finite or need more than `DECIMAL(18,2)` are
  `TYPE_MISMATCH`; an out-of-range `source.lsn` or `source.ts_ms` is an `EnvelopeError`. Otherwise one
  odd value would crash the whole batch at insert. Violation messages name the column and rule, not
  the value (the quarantine row keeps the message).
- **D-041 · 2026-12-09 · Loader and compatibility details where the design was silent.**
  `owner`, `description` and `tracked_columns` must be non-empty; `max_length` is at least 1;
  `allowed_values` must match the column type; every `*.yaml` in an entity folder must be `v<N>.yaml`.
  "Check tightened" means a new check kind, a higher `min`, a lower `max`, `max_length` or tolerance,
  a removed allowed value, or any new regex. All versions are compared, drafts included.
- **D-042 · 2026-12-09 · `contracts/loader.py` exceeds the 250-line aim.**
  Same reason as D-030: the INTERFACES file tree has one loader module.
- **D-043 · 2026-12-09 · CI runs `cdc contracts check`, and `test_schema` compares `schema.py` with the DDL in INTERFACES.md.**
  The document and the code cannot drift apart unnoticed.
- **D-044 · 2026-12-09 · Query parameters are checked by the DuckDB adapter.**
  Only `@name`s that were supplied are rewritten to `$name`, so an `@` inside a literal survives, and
  each statement gets only the parameters it uses (DuckDB rejects extra ones). A value of `None`, a
  naive datetime or another type is a `ValueError` (a `WarehouseError` inside `publish`).
- **D-045 · 2026-12-09 · Opening the DuckDB file retries only when it is locked.**
  Other errors fail at once. A read-only open of a missing file says to run `cdc init-warehouse`; a
  writing open creates the parent folder.
- **D-046 · 2026-12-09 · `insert_rows` is all or nothing, and checks table and column names first.**
  Wrong names are a `ValueError` and nothing is written.
- **D-047 · 2026-12-09 · `cdc query` doubles `{` and `}` before running the SQL.**
  `WarehouseAdapter.query` treats its argument as a template, and typed SQL is not one. So table names
  are written plainly, and DuckDB struct literals work.
- **D-048 · 2026-12-09 · DuckDB inserts stay `executemany`, as INTERFACES says, although it is slow.**
  Measured on the development Mac (1,000 and 5,000 rows into `raw_cdc_events` and `fact_orders`):
  about 800 to 1,700 rows per second. Multi-row `VALUES` was no faster (about 1,000). Revisit if the
  Phase 12 throughput figures need it. `cli.py` is also slightly over the 250-line aim.
- **D-049 · 2026-12-09 · `make reset` also deletes the DuckDB file (resolves D-032).**
  A new source database restarts its LSNs, so an old warehouse would skip new events as stale.
  BigQuery tables are not touched.
- **D-050 · 2026-12-09 · The Kafka source stops with an error rather than guessing.**
  A configured topic that does not exist is a `KafkaIOError`, not an empty batch (which the freshness
  monitor would count as success); an empty source table therefore needs a row before its first
  snapshot. A committed offset above the high watermark is an `OffsetOutOfRangeError`, like one below
  the low watermark. `read_range` checks the low watermark first, because `auto.offset.reset=earliest`
  would skip lost events silently.
- **D-051 · 2026-12-09 · `commit` warns only when a non-empty range was already committed.**
  An idle partition is already at its end offset in every batch, which is not worth a warning.
- **D-052 · 2026-12-09 · Small choices in the batch commands and landing.**
  `cdc batch show` prints the JSON columns as nested JSON. `batch start`, `extract` and `commit` load
  the contracts (the context requires them), so a broken contract stops them with exit 2. A message
  that is not valid UTF-8 is landed with replacement characters instead of blocking the pipeline.
- **D-053 · 2026-12-09 · `cli.py` and `kafka_io.py` exceed the 250-line aim.**
  Same reason as D-030: the INTERFACES file tree has one module for each.
- **D-054 · 2026-12-09 · Gate details where the design was silent.**
  A ratio or lag exactly at its threshold passes. The schema gates count events, not columns.
  Unreadable messages count toward their entity's quarantine rate. `--allow-gates` is checked before
  any work is done, so a refused override changes nothing.
- **D-055 · 2026-12-09 · One alert per failed gate, coded `<gate id>_<NAME>`.**
  Blocking failures are CRITICAL; alert-only and overridden ones are WARNING. A failed webhook logs
  only the error type, because the URL is a secret and some errors quote it.
- **D-056 · 2026-12-09 · `pipeline/steps.py` exceeds the 250-line aim.**
  Same reason as D-030: the INTERFACES file tree has one steps module. Phase 9 added `audit`,
  `publish` and `run_batch`, which brought it to about 450 lines.
- **D-057 · 2026-12-09 · What the transforms return, where the design was silent.**
  A `ChangeSet` holds only the rows that changed: for a dimension, each closed old version and each
  new version in its final state, key by key in ascending order; for the fact table, each changed
  order. A key whose events were all stale or no-change contributes no rows. A `no_change` does not
  move the current version's `source_lsn`, as in the DESIGN §9.3 example, so replaying such an event
  is a no-change again.
- **D-058 · 2026-12-09 · `canonical_value` refuses types it was not written for.**
  A float or a date raises `TypeError` instead of being hashed some arbitrary way, so a future
  column type cannot quietly change what counts as a change.
- **D-059 · 2026-12-09 · `tests/builders.py` gained `make_stg_row`.**
  It builds a staging row as `validate` writes it (a delete carries only its key) and is used by the
  transform tests and by Phase 9.
- **D-060 · 2026-12-09 · Audit gates are replaced, not appended, when `audit` runs again.**
  `audit` keeps the gates `validate` recorded (G2 to G9) and swaps G10 to G14 for the new run, so a
  repeated call leaves one result per gate.
- **D-061 · 2026-12-09 · G11 also checks the batch's own arithmetic.**
  Besides the three table counts of DESIGN §8.3 it fails when skipped + staged + quarantined is not
  the events read, or when one of those counters is missing.
- **D-062 · 2026-12-09 · A failed invariant is reported as a P-gate result.**
  `invariant_failures` turns the failed check ids into BLOCK results (P0 to P3) whose message names
  the check, for example `P1_customer`. They are stored with the batch and sent as CRITICAL alerts.
- **D-063 · 2026-12-09 · `build_marts` with no `--batch-id` uses the latest COMMITTED batch.**
  With none committed yet the CLI stops with exit code 4 instead of writing a mart labelled with an
  invented batch.
- **D-064 · 2026-12-09 · `tests/scenario.py` and a moving clock for multi-batch tests.**
  `live_ctx` starts its clock at 12:00 on 2026-12-09 so scenario events (all earlier) pass the
  `not_in_future` check. `target_tables` leaves out the mart's `built_at` and `batch_id` so two
  rebuilds of the same data compare equal.
- **D-065 · 2026-12-09 · A blocked batch is final, and the next run reads the same events.**
  This is DESIGN §11 working as written. Seen live: a generator run with 3% bad rows made 2 of 20
  product events invalid, G8 blocked every run until `--allow-gates G8`, and the override is stored
  on the batch.
- **D-066 · 2026-12-09 · The Airflow image also copies `README.md`.**
  `pyproject.toml` names it as the package readme, and `pip install -e` fails without it.
- **D-067 · 2026-12-09 · Compose reads the same settings file `make` does.**
  The `airflow` service has `env_file: ${ENV_FILE:-.env}`, and the Makefile now runs compose with
  `ENV_FILE=<the file it passes to --env-file>`. Without this a throwaway env file (a test stack on
  other ports and passwords) would have given the container the wrong passwords. The data mount is
  `${DATA_DIR:-./data}:/data`, so a test stack can use another folder than the real warehouse.
  Both default to what DESIGN §2.4 says.
- **D-068 · 2026-12-09 · Airflow starts with its DAGs paused and no tables.**
  The entrypoint does only what the build plan lists (migrate, pool, standalone). The warehouse is
  created by hand once, `docker compose exec airflow /opt/cdc-venv/bin/cdc init-warehouse`, and the
  DAGs are unpaused by hand; the README says how.
- **D-069 · 2026-12-09 · The image starts through Airflow's own entrypoint.**
  `CMD ["bash", "/opt/cdc-entrypoint.sh"]`: Airflow's entrypoint runs a command that is not an
  `airflow` subcommand as it is, so its start-up checks still run. The health check calls
  `/api/v2/monitor/health`, which needs no login.
- **D-070 · 2026-12-09 · DAG files use literals so a test can read them.**
  Values are constants, `+` on strings and `timedelta(...)`, no loops or helpers, so
  `tests/unit/test_dag_files.py` reads them with `ast`. `pool` is set on each task rather than in
  `default_args`, and `retry_exponential_backoff=True` marks the two "exponential" rows of §15.2.
- **D-071 · 2026-12-09 · Rules for the M checks the design left open.**
  All six are ALERT checks and alert as WARNING. M1 counts the newest COMMITTED or EMPTY batch, so a
  run of BLOCKED batches goes stale on purpose, and no finished batch at all fails. M3 and M6 pass
  when there is nothing to measure. M4 uses `connector.is_running` (the connector and at least one
  task RUNNING). M5 fails when the slot does not exist. A check that cannot run fails with the
  exception type and text in its message.
- **D-072 · 2026-12-09 · Test stubs for the monitor live in `tests/fakes.py`.**
  `StubSource`, `StubConnect`, `FakeConnection`, `lag` and `status`, shared by the unit and CLI
  tests; `tests/builders.py` gained `make_batch`.
- **D-073 · 2026-12-09 · Overriding a gate means clearing the whole run, and the variable applies to every run.**
  A BLOCKED batch is final, so only a run that starts again at `start_batch` plans a new batch that
  validates with the override. `cdc_allow_gates` is read by whichever `validate` runs next, scheduled
  or manual, so it should be set only while the failed run is being cleared. Seen live: with it set to
  G9, a re-run committed 753 mass-delete events (738 of 746 order events were deletes); before that,
  the same events had turned `validate` red.

## Phase 11 — BigQuery adapter

- **D-074 · 2026-12-09 · The live BigQuery checks have NOT been run.**
  No Google Cloud project or credentials were available while building Phase 11. What is verified:
  the unit tests with a mocked `bigquery.Client` (what is sent, the golden publish script, error
  mapping), lint, types, and mutation checks of those tests. What is not: `test_adapter_contract[bigquery]`
  (opt-in, `RUN_BQ_TESTS=1`), `cdc init-warehouse` and `cdc run-batch` on BigQuery, and bytes billed. The
  golden script was generated from the code and read by hand against DESIGN §13.3, which is a check of
  its shape, not of BigQuery accepting it. Record the live outcome here when it has been run.
- **D-075 · 2026-12-09 · Errors are raised after a script ran, not by inspecting job state.**
  `publish` runs one script job and waits. Any exception whose text holds `INVARIANT_FAILED:<id>` becomes
  `InvariantViolationError` (ids deduplicated, in order of appearance, because BigQuery can repeat the
  message in the error and in the job details); anything else becomes `WarehouseError("publish rolled
  back: ...")` with the original as `__cause__`. Failures before the script (a bad row, a failed load)
  are `WarehouseError("publish failed before the transaction: ...")` and nothing has changed in the
  target tables.
- **D-076 · 2026-12-09 · Change tables are named after `params["batch_id"]`; without one, a random suffix.**
  INTERFACES §6.2 names them `_chg_<table>_<batch_id>`, but `publish` has no batch parameter, only `params`.
  The real pipeline always passes `batch_id`; the contract tests sometimes pass `{}`, so the adapter falls
  back to 12 random hex characters. A `batch_id` that is not letters, digits and `_` is rejected with
  `ValueError`, because it ends up in a table name.
- **D-077 · 2026-12-09 · An empty change set becomes an empty table, not a skipped statement.**
  A load job needs at least one row, so for no rows the adapter creates the table empty with the explicit
  schema. This keeps the script the same shape for every publish, and replace mode still empties the
  target (`DELETE ... WHERE TRUE`) when the change set is empty. Each change table gets an `expires` of
  one day right after it is loaded, as INTERFACES §6.2 asks, and is dropped after the publish, also when
  the publish fails.
- **D-078 · 2026-12-09 · `replace_table` is one transaction script, like `publish`.**
  `DELETE ... WHERE TRUE` and `INSERT ... <select>` inside `BEGIN TRANSACTION`, rolled back on error, then a
  `COUNT(*)` for the row count (a script job reports no affected-row count of its own).
- **D-079 · 2026-12-09 · The BigQuery client is imported only when the backend is bigquery.**
  `make_warehouse` imports the adapter inside the bigquery branch, so a DuckDB-only run (and every Airflow
  task that never touches BigQuery) does not pay for importing the Google client.
- **D-080 · 2026-12-09 · The live contract tests share one dataset per module and empty it between tests.**
  Creating 11 tables takes seconds and costs API calls, so the `bigquery` fixture creates
  `cdc_test_<random6>` once, runs `TRUNCATE TABLE` on every table before each test, and deletes the
  dataset at the end. Tests therefore do not run in parallel against it.
- **D-081 · 2026-12-09 · `credentials/.gitkeep` created.**
  `.gitignore` already ignored `credentials/*` except `.gitkeep`, but the folder did not exist.

## Phase 12 — Rebuild, metrics, reconcile, chaos, final documents

- **D-082 · 2026-12-09 · Rebuild reuses `steps._check_events` instead of copying it.**
  The replay must sort raw events exactly as `validate` did, so it imports the private helper
  (`_check_events`) from `pipeline/steps.py` rather than duplicating the loop or renaming it in a
  finished phase. If it ever gets a second caller, make it public in `steps.py`.
- **D-083 · 2026-12-09 · Percentiles are linear interpolation, computed exactly.**
  `percentile(values, p)` interpolates between ranks (so p50 is the usual median, the mean of the two
  middle values for an even count) using `Fraction`, so that p95 of 1..100 is 95.05 and not
  95.05000000000001. DESIGN §17 does not name a method.
- **D-084 · 2026-12-09 · Metrics count COMMITTED batches only; the status table counts all.**
  Events, quarantine rate, throughput and step durations come from COMMITTED batches that *started* in
  the window; `batches_by_status` counts every batch that started in it. Latency is
  `committed_at - source_ts` of staged, non-snapshot events of those batches, so it covers only what
  has not been purged from staging, and a snapshot read (whose source time is when the row was
  last changed, possibly long ago) is left out. Sustained events/s divides by the window length, not
  by the span of the data.
- **D-085 · 2026-12-09 · Reconcile excuses a key when its newest quarantined event is newer than the warehouse's.**
  For each key the warehouse's newest LSN is the maximum over all versions of the key (deleted ones
  included; `fact_orders` has one row); a key with no row in the warehouse counts as LSN -1, so a
  quarantined insert is excused. An event quarantined with an *equal or lower* LSN excuses nothing:
  it was already applied or superseded. Quarantine rows without an entity, key or LSN (envelope
  errors) cannot excuse anything. `excluded_pending_quarantine` counts the excused keys that appear
  on either side, not every excused key.
- **D-086 · 2026-12-09 · Reconcile compares current, not deleted rows, on tracked columns only.**
  Warehouse side: `is_current AND NOT is_deleted` for dimensions, `NOT is_deleted` for the fact.
  Source rows are selected by the contract's column names and typed so that they hash like staged
  values (prices to two decimals, timestamps to UTC). The source `SELECT` is built with
  `psycopg.sql.Identifier` from the contract's `source_table`.
- **D-087 · 2026-12-09 · Rebuild refuses on PUBLISHED as well, skips P0, and marks the mart with the last batch.**
  `IN_FLIGHT_STATUSES` does not include PUBLISHED, but a published batch is about to have its offsets
  committed by recovery, so rebuilding under it would race. The publish uses the checks P1 to P3 (P0
  marks a batch, and there is none to mark). `build_marts` gets the id of the newest committed batch.
  With no committed batch it does nothing and returns zero counters. `loaded_at` of replayed rows is
  the batch's `published_at`, which equals the `now` of its publish.
- **D-088 · 2026-12-09 · `cdc rebuild-history` without `--yes` is a configuration error (exit 2).**
  The flag is `store_true` and the handler raises `ConfigError`, so the message says what to do.
  `cdc reconcile` exits 3 on any difference, like a blocked gate (INTERFACES §2).
- **D-089 · 2026-12-09 · `tests/e2e_support.py`, and `FakeSourceDb` in `tests/fakes.py`.**
  Shared helpers for the two e2e files, and a fake source database (`execute(...).fetchall()`) for the
  reconcile tests.
- **D-090 · 2026-12-09 · The chaos tests drive the batches by hand with the DAG paused.**
  Scheduler runs would race the injected faults. Scenario (c) kills the Airflow container a fixed
  delay (`E2E_KILL_DELAY_SECONDS`, default 2 s) after starting `publish` in it, so *where* the kill lands
  is a race; the test accepts AUDITED, PUBLISHED or COMMITTED and prints which one it saw, and the
  end state must be the same either way.
- **D-091 · 2026-12-09 · The full-pipeline test compares quarantined keys, not quarantined counts.**
  The plan says the quarantine count equals the manifest's bad-row count. It does not, and cannot:
  a row written with a bad value stays bad in the source, so every later update of it carries the bad
  value and is quarantined too (seen live: 10 quarantined product events from 3 bad products). The test
  therefore checks that the set of (entity, key) pairs in `quarantine_events` equals the set in the
  manifest. For the same reason the traffic uses `--bad-rate 0.01`: at 0.02 on a small seed, one bad
  product updated several times pushed a batch over the 5 % quarantine gate (G8) and the pipeline
  stopped the line, as designed. The test also unpauses `cdc_load` (DAGs start paused) and restores
  its previous state afterwards.

- **D-092 · 2026-12-09 · The full-pipeline test overrides G8 for its own run.**
  Even at `--bad-rate 0.01` with 200/50/500 seed rows, a 5-minute run quarantined 7 of 127 product
  events in one batch (a few bad products, each updated again with its bad value still in it), so G8
  blocked the batch and, because a blocked batch is final and its successors re-read the same
  offsets, every later run. Lowering the rate until nothing blocks would make the test depend on luck.
  The test sets the Airflow Variable `cdc_allow_gates=G8` (the documented override, D-073) and
  restores the previous value at the end. It still proves the gate fired: the BLOCKED batches stay in
  `batch_metadata`.
