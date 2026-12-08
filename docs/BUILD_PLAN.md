# BUILD_PLAN — cdc-pipeline

12 phases, one coding session each, in build order. Every phase ends with the project runnable and
`make lint typecheck test` green. Names, signatures and DDL come from
[INTERFACES.md](INTERFACES.md); behaviour from [DESIGN.md](DESIGN.md). Read CONTEXT.md first.

Rules for every phase:
- Build only what the phase lists. If something from INTERFACES is needed earlier, add the smallest
  piece and note it in DECISIONS.md.
- Tests named below are the minimum; each bullet is at least one test function.
- `unit` tests are pure (no files except fixtures, no network). `integration` tests use DuckDB
  `:memory:` and `FakeEventSource`, no Docker. `e2e` tests need `make up` and are marked
  `@pytest.mark.e2e`; CI skips them.
- Finish with: update README "Status", add DECISIONS.md entries, one commit `phase N: <goal>`.

| # | Phase | Week |
|---|---|---|
| 1 | Project skeleton, config, shared types | 1 |
| 2 | Source database and traffic generator | 1 |
| 3 | Kafka and Debezium | 1 |
| 4 | Envelope parsing, data contracts, table schemas | 2 |
| 5 | Warehouse adapter on DuckDB | 2 |
| 6 | Kafka extraction and batch state | 2 |
| 7 | Validate step and batch gates | 3 |
| 8 | SCD2 and fact transforms (pure) | 3 |
| 9 | Audit, publish, commit, marts — full batch | 3 |
| 10 | Airflow orchestration, monitoring, alerts | 4 |
| 11 | BigQuery adapter | 4 |
| 12 | Replay, metrics, reconciliation, chaos, docs | 4 |

---

## Phase 1 — Project skeleton, config, shared types

**Goal:** an installable `cdc_pipeline` package with config, logging, errors, shared types and CI.

**Files**
`pyproject.toml`, `requirements.txt`, `requirements-dev.txt`, `Makefile`, `.gitignore`,
`.env.example`, `README.md`, `DECISIONS.md` (append), `.github/workflows/ci.yml`, `data/.gitkeep`,
`credentials/.gitkeep`, `src/cdc_pipeline/{__init__,cli,config,errors,logging_setup,timeutil,types,batch_ids}.py`,
`tests/conftest.py`, `tests/unit/test_config.py`, `tests/unit/test_batch_ids.py`,
`tests/unit/test_types.py`, `tests/unit/test_timeutil.py`, `tests/unit/test_errors.py`,
`tests/unit/test_logging.py`, `tests/unit/test_cli_basic.py`.

**Requirements**
1. `git init` inside the project folder (it currently sits inside a repo rooted at the Desktop).
2. `requirements.txt` pins exactly: `duckdb==1.1.3`, `confluent-kafka==2.6.1`, `PyYAML==6.0.2`,
   `psycopg[binary]==3.2.3`, `google-cloud-bigquery==3.27.0`. `requirements-dev.txt`: `-r
   requirements.txt`, `pytest==8.3.4`, `ruff==0.8.4`, `mypy==1.13.0`, `types-PyYAML==6.0.12.20240917`.
   Verify each installs on Python 3.11 (macOS arm64 and Linux CI). If a pin fails, choose the nearest
   working version and log it in DECISIONS.md.
3. `pyproject.toml`: package in `src/`, console script `cdc = "cdc_pipeline.cli:main"`; ruff
   `line-length = 100`, `target-version = "py311"`, rules `E,F,I,B,UP,SIM`; mypy `strict = true` on
   `src/cdc_pipeline` with `ignore_missing_imports` only for `confluent_kafka` and `google.*`; pytest
   `testpaths = ["tests"]`, markers `e2e` and `bigquery`, `addopts = "-m 'not e2e and not bigquery'"`.
4. Makefile targets (this phase): `venv`, `install`, `lint` (ruff check + format --check),
   `format`, `typecheck`, `test`, `test-e2e` (`pytest -m e2e`).
5. `config.py`, `errors.py`, `logging_setup.py`, `timeutil.py`, `types.py`, `batch_ids.py` exactly as
   INTERFACES §3–§4.3 and §5. `.env.example` lists every variable of INTERFACES §5 with defaults;
   secrets as `change-me`.
6. `cli.py`: argparse with subcommands `--version` and `config show` only; every other command is
   added by later phases. `main` catches `CdcError`, logs it, returns `exit_code_for(exc)`.
7. CI: Python 3.11, install dev requirements + `pip install -e .`, run `make lint typecheck test`.

**Tests**
- `test_config`: defaults equal INTERFACES §5; env overrides parse types; bad int → `ConfigError`;
  `WAREHOUSE_BACKEND=bigquery` without `BQ_PROJECT` → `ConfigError`; `masked()` hides both
  passwords; `topic_for("orders") == "cdc.public.orders"`; `source_dsn()` without password → `ConfigError`.
- `test_batch_ids`: format matches `BATCH_ID_PATTERN`; deterministic with seeded rng; ids sort by
  time; `validate_batch_id` rejects `"b_x"`, `"../etc"`, `""`.
- `test_types`: `OffsetRange.count`, `to_dict/from_dict` round trip; `BatchRecord.to_row/from_row`
  round trip including JSON columns; `ChangeCounters.__add__` and `noop`; `ValidationResult.ok` and
  `has_schema_violation`.
- `test_timeutil`: `parse_iso_utc` accepts `Z` and `+05:30` (converted to UTC), rejects naive;
  naive/aware round trip; `isoformat_z` format; `OPEN_END` and `EPOCH_START` values.
- `test_errors`: `exit_code_for` returns 2, 3, 4, 99, 1 for ConfigError, GateBlockedError,
  BatchStateError, EmptyBatchSignal, KafkaIOError and for a plain `RuntimeError`.
- `test_logging`: a log call inside `log_context(batch_id="b")` produces one JSON line on stderr with
  `batch_id`.
- `test_cli_basic`: `main(["--version"]) == 0`; `config show` prints JSON with `"***"` for secrets.

**Manual checks**
- `python3.11 -m venv .venv && source .venv/bin/activate && make install`
- `cdc --version` and `cdc config show` work; `make lint typecheck test` passes.
- `git status` shows `.env` and `data/*` are ignored.

**Done when**
- Package installs, CLI runs, all listed tests pass, CI workflow file is valid, pins verified.

**Concepts to explain**
1. Reproducible environments: why exact version pins and a lock-step dev/CI setup.
2. 12-factor configuration: settings from env, secrets never in git.
3. Structured (JSON) logging and correlation fields such as `batch_id`.

---

## Phase 2 — Source database and traffic generator

**Goal:** a running Postgres source with realistic, seeded traffic, including bad data and scenarios.

**Files**
`docker-compose.yml` (service `postgres` only), `postgres/init/01_schema.sql`, `postgres/init/02_roles.sh`,
`src/cdc_pipeline/generator/{__init__,seed,bad_data,traffic}.py`, `cli.py` (add `seed`, `generate`),
`Makefile` (add `up`, `down`, `reset`, `psql`, `seed`, `generate`; targets that run the pipeline
load `.env`, see DECISIONS.md D-026),
`tests/unit/test_bad_data.py`, `tests/unit/test_traffic.py`, `tests/e2e/test_source_db.py`.

**Requirements**
1. Compose service per DESIGN §2.4 (postgres row): env `POSTGRES_DB=shop`, `POSTGRES_PASSWORD`,
   `SOURCE_DB_PASSWORD`, `DEBEZIUM_DB_PASSWORD` from `.env`; healthcheck `pg_isready`; named volume.
2. `01_schema.sql` and `02_roles.sh` exactly per DESIGN §3 (tables, trigger, `REPLICA IDENTITY FULL`,
   roles `app` and `debezium`, publication `cdc_publication`, tables owned by `app`).
3. `seed_database`: inserts N customers (tiers bronze/silver/gold, cities from a fixed list of 10,
   emails `firstname.lastname<n>@example.com`), M products (categories from the contract list,
   prices 1.00–500.00), K orders (existing customer and product, quantity 1–5, status `placed`).
   Deterministic for a given `rng`. Valid data only. Returns counts.
4. `run_traffic`: paces operations at `rate_per_second` using `sleep_fn`; each operation is its own
   transaction; operation chosen by `choose_operation` using `OPERATION_WEIGHTS`.
   - `update_customer`: change one of city / tier / email. `update_product`: change price ±(1–20)%.
   - `update_order_status`: `placed→paid|cancelled`, `paid→shipped`; orders already shipped or
     cancelled are not chosen. `delete_order`: a random `cancelled` order. `delete_customer`: a
     customer with no orders. If no candidate exists, perform the matching insert instead.
   - With probability `bad_data_rate`, an insert/update on an entity uses `make_bad_values` with a
     random kind from `BAD_KINDS_BY_ENTITY[entity]`, and writes a manifest line.
   - Scenarios (run first, then continue as `steady` for the remaining duration):
     `burst` = rate × 10 for the whole duration; `mass_delete` = delete 60 % of orders in one
     transaction; `schema_drift` = `ALTER TABLE customers ADD COLUMN IF NOT EXISTS loyalty_points
     INTEGER` then update 20 customers setting `loyalty_points`; `orphans` = insert 20 orders with
     `customer_id = 900000000 + n` (manifest kind `orphan_order`).
5. `make_bad_values` per kind: `invalid_email` → `"not-an-email"`; `bad_tier` → `"platinum"`;
   `null_name` → `name=None`; `future_updated_at` → `updated_at = now + 1 day`;
   `negative_price` → `-5.00`; `bad_category` → `"weapons"`; `zero_quantity` → `0`;
   `bad_status` → `"lost"`.
6. CLI `cdc seed` and `cdc generate` per INTERFACES §2, connecting with `settings.source_dsn()`.

**Tests**
- `test_bad_data`: every kind in `BAD_KINDS_BY_ENTITY` returns values that violate the matching
  contract rule (assert on the value, contracts arrive in Phase 4); unknown kind → `ValueError`.
- `test_traffic`: `choose_operation` with `random.Random(1)` over 10 000 draws is within ±2 % of
  weights; `append_manifest` writes valid JSON lines with keys `ts, entity, pk, op, kind`;
  pacing calls `sleep_fn` with `1/rate` (fake clock, no DB: pass a fake connection object that
  records SQL).
- `test_source_db` (e2e): tables exist; `relreplident = 'f'` for all three; publication contains the
  three tables; role `debezium` has `rolreplication`; role `app` is a member of `pg_monitor` and can
  `SELECT * FROM pg_replication_slots`; trigger bumps `updated_at` on update;
  `seed_database` counts match.

**Manual checks**
- `cp .env.example .env` (set passwords), `make up`, `make seed`.
- `make psql` → `SELECT tier, count(*) FROM customers GROUP BY 1;`
- `make generate ARGS="--duration 30 --bad-rate 0.1 --seed 7"` → summary JSON; manifest has lines.
- `SHOW wal_level;` returns `logical`.

**Done when**
- `make up && make seed && make generate` works from a clean clone; all tests pass (`make test-e2e`
  for the e2e file).

**Concepts to explain**
1. What the WAL is and why `wal_level=logical` is required for CDC.
2. Replica identity (DEFAULT vs FULL) and what `before` contains.
3. Least privilege: separate app and replication roles; publication created by an admin.

---

## Phase 3 — Kafka and Debezium

**Goal:** every source change appears as a Debezium JSON event in the right Kafka topic.

**Files**
`docker-compose.yml` (add `kafka`, `connect`), `debezium/postgres-connector.json`,
`src/cdc_pipeline/connector.py`, `cli.py` (add `connector register|status|restart`),
`Makefile` (add `register`, `topics`, `consume TOPIC=…`), `tests/unit/test_connector.py`,
`tests/fixtures/debezium/{customers_read,customers_create,customers_update,customers_delete,products_update,orders_create}.json`,
`tests/e2e/test_debezium_flow.py`.

**Requirements**
1. Compose services per DESIGN §2.4; `connect` depends on healthy `kafka` and `postgres`.
2. Connector JSON exactly the keys and values of DESIGN §4.1 (config object only).
3. `render_connector_config` uses `string.Template.substitute`; `cdc connector register` renders with
   `os.environ`, `PUT /connectors/{CONNECTOR_NAME}/config`, then prints status. Retries connection
   refused for up to 60 s (Connect starts slowly).
4. `ConnectClient` with `urllib.request` only; raises `ConnectorError` with HTTP status and body.
5. Capture one real message of each kind into `tests/fixtures/debezium/` (value JSON only, pretty
   printed). Make sure the LSN, ts_ms and values are real.
6. `make topics` lists topics; `make consume TOPIC=cdc.public.customers` runs the console consumer
   from the beginning with `--max-messages 5`.

**Tests**
- `test_connector`: rendering substitutes `${DEBEZIUM_DB_PASSWORD}`; missing variable →
  `ConfigError`; rendered config has `plugin.name == "pgoutput"` and `snapshot.mode == "initial"`;
  `ConnectClient` against a local `http.server` stub (thread) — PUT body equals config, 500 →
  `ConnectorError`, connection refused → `ConnectorError`.
- `test_debezium_flow` (e2e): after `register`, status RUNNING; snapshot `r` events exist for seeded
  customers; an INSERT, UPDATE, DELETE in Postgres produce `c`, `u` (with full `before`), `d` events
  within 30 s; message key is `{"customer_id": n}`; `price` is a string; `updated_at` ends with `Z`;
  three partitions per topic.

**Manual checks**
- `make up && make seed && make register` → `"state": "RUNNING"`.
- `make topics` shows `cdc.public.customers|products|orders` and `__debezium-heartbeat.cdc`.
- `make consume TOPIC=cdc.public.orders`; update an order in `make psql`; see the `u` event.
- `SELECT slot_name, active, confirmed_flush_lsn FROM pg_replication_slots;` shows `cdc_slot`.

**Done when**
- The connector runs, events for all ops are visible, fixtures are real captures, tests pass.

**Concepts to explain**
1. Initial snapshot vs streaming, and what `op = "r"` means.
2. Why the message key is the primary key: partitioning and per-key ordering.
3. At-least-once delivery in Kafka Connect and why duplicates carry the same LSN.

---

## Phase 4 — Envelope parsing, data contracts, table schemas

**Goal:** parse Debezium events and validate them against versioned YAML contracts.

**Files**
`src/cdc_pipeline/envelope.py`, `src/cdc_pipeline/contracts/{__init__,models,loader,validator,compat}.py`,
`src/cdc_pipeline/warehouse/{__init__,schema}.py`, `contracts/{customers,products,orders}/v1.yaml`,
`cli.py` (add `contracts check`), `tests/builders.py`, `tests/fixtures/contracts/…`,
`tests/unit/test_envelope.py`, `tests/unit/test_contract_loader.py`, `tests/unit/test_validator.py`,
`tests/unit/test_compat.py`, `tests/unit/test_schema.py`.

**Requirements**
1. `envelope.py` per INTERFACES §4.5 and DESIGN §6.
2. Contracts per DESIGN §7.2 and §7.5 (customers exactly as shown; products and orders as described).
3. Loader rules DESIGN §7.3; validator algorithm DESIGN §7.4 (parameter `reference_time`);
   `to_staging_row`, `to_quarantine_row`, `envelope_quarantine_row` produce rows whose keys equal the
   `TableSchema` column names; `violation_rules` = sorted distinct rule names joined by `,`.
4. `warehouse/schema.py`: every `TableSchema` of INTERFACES §6.1 (columns, logical types,
   nullability, logical keys, partition/cluster metadata) and `duckdb_ddl()` producing exactly that DDL.
5. Compatibility rules DESIGN §7.6; `check_registry` uses `schema.TABLES`.
6. `tests/builders.py`: `make_envelope(entity, op, row, lsn, ts_ms, before=None) -> str`,
   `make_raw_event(topic, partition, offset, value, batch_id="b_20261209T101500_3fa9c2") -> RawEvent`.
7. `tests/fixtures/contracts/`: `bad_version_mismatch/customers/v2.yaml` (says 3),
   `bad_unknown_check/…`, `bad_two_active/…`, `compat_v2_removes_column/…`,
   `compat_v2_type_change/…`, `compat_v2_new_required/…`, `compat_v2_ignored_column/…` (valid).

**Tests**
- `test_envelope`: each fixture in `tests/fixtures/debezium/` normalises (op, lsn, ts, row); tombstone
  → `None`; invalid JSON, `op="x"`, missing `source.lsn`, string `lsn`, missing `after` for `u`,
  missing `before` for `d`, unknown topic → `EnvelopeError`; `compute_event_ts` returns `updated_at`
  for `r` and `source_ts` for `u`/`d`.
- `test_contract_loader`: the three real contracts load; registry `active_versions()`; each bad
  fixture raises `ContractError` with a helpful message; tracked column = PK → error; `scd2` on
  orders → error; missing `updated_at` column → error.
- `test_validator`: valid customer → typed record (`int`, aware UTC `datetime`); valid product
  `price "19.99"` → `Decimal("19.99")`; one test per rule: `PK_INVALID` (null and `"7"`),
  `TYPE_MISMATCH` (`"abc"` for integer, `19.99` float for decimal, `"1.234"` for decimal, naive
  timestamp), `NOT_NULL`, `REGEX`, `ALLOWED_VALUES`, `MIN`, `MAX`, `MAX_LENGTH`, `NOT_IN_FUTURE`
  (just inside and just outside tolerance), `UNKNOWN_COLUMN` (level SCHEMA), `MISSING_COLUMN`;
  ignored column dropped from record; multiple violations accumulate; delete validates only PK;
  nullable `city=None` passes; row builders produce exact table columns.
- `test_compat`: each compat fixture yields the expected severity; ignored-column v2 is clean;
  `check_registry` flags a contract column missing from `stg_customers` (monkeypatched schema).
- `test_schema`: every table in INTERFACES §6.1 exists in `TABLES` with identical column order;
  `duckdb_ddl` output for `dim_customer_scd2` equals the INTERFACES text (whitespace-normalised).

**Manual checks**
- `cdc contracts check` → no ERROR lines, exit 0.
- Edit a copy of a contract to add a non-nullable column as v2 in a temp dir; `cdc contracts check
  --dir <tmp>` → ERROR, exit 2.

**Done when**
- Every rule has a test; real Debezium fixtures validate cleanly; contracts check runs in CI.

**Concepts to explain**
1. Data contract vs schema vs test: who owns it, when it is enforced.
2. Backward-compatible schema evolution and why removing or retyping a column is breaking.
3. Quarantine (row-level) vs block (batch-level) and the reasoning behind each.

---

## Phase 5 — Warehouse adapter on DuckDB

**Goal:** a DuckDB implementation of the warehouse interface, including the atomic publish.

**Files**
`src/cdc_pipeline/warehouse/{sql_templates,base,duckdb_adapter,factory}.py`, `cli.py` (add
`init-warehouse`, `query`), `tests/unit/test_sql_templates.py`,
`tests/integration/test_adapter_contract.py`, `tests/integration/test_duckdb_specific.py`.

**Requirements**
1. `sql_templates.py`: `render`, `param_names`, `select_batch_rows` (other constants arrive in
   Phases 9–10).
2. `base.py` exactly INTERFACES §4.17; `duckdb_adapter.py` per §4.18; `factory.py` returns
   `DuckDBWarehouse` for `duckdb` and raises `ConfigError("bigquery adapter arrives in Phase 11")`
   for `bigquery` until Phase 11.
3. `insert_rows` validates column names against `TABLES[table]` (`ValueError` otherwise) and uses
   explicit column lists.
4. `publish` exactly the 4-step order of INTERFACES §4.17, in one `BEGIN … COMMIT`, rollback on any
   error.
5. `tests/integration/test_adapter_contract.py` uses a fixture `warehouse` parametrised over backends
   (`["duckdb"]` now; Phase 11 adds `"bigquery"` behind the `bigquery` marker). All behavioural tests
   live here so both backends must pass the same suite.

**Tests**
- `test_sql_templates`: `render` qualifies every `{table}`; unknown placeholder → `KeyError`;
  `param_names("… @a … @b_c …") == {"a", "b_c"}`. Templates must never contain `@` or braces inside
  string literals (state this in the module docstring); no test for that case.
- `test_adapter_contract`: `create_tables` twice is fine and all tables have their columns; insert
  + query round-trips int, str, Decimal, bool, aware datetime, date, None; wrong columns →
  `ValueError`; `replace_batch_rows` twice leaves one copy; `delete_batch_rows` returns count;
  `fetch_by_keys` with and without `current_only`, empty keys → `[]`; `publish` upsert replaces only
  listed keys; `replace` mode empties the table first; statements run after upserts and see the new
  rows; a failing check → `InvariantViolationError(["X"])` and **all** tables unchanged; a failing
  statement → `WarehouseError` and unchanged tables; `replace_table` swaps content atomically.
- `test_duckdb_specific`: `@name` → `$name` rewrite and per-statement param filtering; timestamps
  stored naive and returned aware UTC; locked file → `WarehouseLockedError` (monkeypatch
  `duckdb.connect` to raise `duckdb.IOException("Could not set lock")`) after the timeout (use 0.1 s).

**Manual checks**
- `cdc init-warehouse` creates `data/warehouse.duckdb`.
- `cdc query "SELECT table_name FROM information_schema.tables ORDER BY 1"` lists the 10 tables.

**Done when**
- The adapter contract suite passes on DuckDB; publish is proven atomic by tests.

**Concepts to explain**
1. The adapter (ports and adapters) pattern and why business logic stays backend-agnostic.
2. Transactions and atomicity: what "all or nothing" means for publish.
3. Why analytical warehouses don't enforce primary keys, and how audits replace them.

---

## Phase 6 — Kafka extraction and batch state

**Goal:** plan bounded offset ranges, extract them to `raw_cdc_events`, and track batch state.

**Files**
`src/cdc_pipeline/kafka_io.py`, `src/cdc_pipeline/pipeline/{__init__,state,batch_store,steps}.py`
(`PipelineContext`, `RecoveryReport`, `recover`, `start_batch`, `extract`, `commit_offsets`),
`cli.py` (add `batch start|extract|commit|show`), `tests/fakes.py`, `tests/unit/test_state.py`,
`tests/integration/test_batch_store.py`, `tests/integration/test_start_extract_commit.py`,
`tests/e2e/test_kafka_source.py`.

**Requirements**
1. `KafkaEventSource` per INTERFACES §4.4: partitions from `list_topics`, `committed()`,
   `get_watermark_offsets()`; read with `assign()` + `poll(1.0)` until every partition's position
   ≥ `end_offset`; ignore messages at offsets ≥ `end_offset`; wrap `KafkaException` in `KafkaIOError`.
2. `FakeEventSource` per INTERFACES §4.4 note, supporting failure injection.
3. `state.py` per INTERFACES §4.21. `BatchStore` per §4.22 using `insert_rows` and parameterised
   `UPDATE` templates; JSON columns encoded with `json.dumps(..., sort_keys=True)`.
4. Steps per DESIGN §11.3 and §12.2: `start_batch` runs `recover` first, plans with
   `settings.topics` and `max_events_per_partition`, creates the row (`gate_results="[]"`,
   `step_durations_ms="{}"`), status `EMPTY` (with `finished_at`) if every range is empty.
   `extract` writes `RawEvent.to_row()` via `replace_batch_rows`. `commit_offsets` commits and sets
   COMMITTED (it is only reachable through tests until Phase 9).
5. CLI: `cdc batch start` prints only the batch_id on stdout.

**Tests**
- `test_state`: every allowed and forbidden transition; same-status allowed; `require_status` raises
  `EmptyBatchSignal` for EMPTY and `BatchStateError` otherwise.
- `test_batch_store`: create/get/update round trip; `finished_at` set on terminal statuses;
  `add_step_duration` merges; `list_by_status` ordering; `latest_success`; unknown id →
  `BatchNotFoundError`.
- `test_start_extract_commit`: ranges start at committed offset, or 0 when none; capped at
  `max_events_per_partition`; all-empty → EMPTY; extract writes exactly the planned messages in
  order; extract re-run is idempotent; extract on EMPTY → `EmptyBatchSignal`; read failure leaves
  status STARTED; `recover` commits PUBLISHED batches, abandons in-flight ones, leaves BLOCKED;
  `commit_offsets` moves committed offsets to `end_offset` and is a no-op on COMMITTED; committed
  offset below low watermark → `OffsetOutOfRangeError`.
- `test_kafka_source` (e2e): against the running stack, plan → read → message count equals Σ count;
  commit; `lag()` shows the committed offsets.

**Manual checks**
- `cdc init-warehouse && cdc batch start` prints an id; `cdc batch extract --batch-id <id>`;
  `cdc query "SELECT kafka_topic, count(*) FROM raw_cdc_events GROUP BY 1"`.
- `cdc batch show --batch-id <id>` shows EXTRACTED and offset ranges.

**Done when**
- Bounded extraction works against real Kafka, state transitions are enforced, tests pass.

**Concepts to explain**
1. Consumer groups and offsets; `assign()` vs `subscribe()` and why we avoid rebalances.
2. High watermark and bounded batches over an unbounded stream.
3. A batch state machine as the basis for idempotent, restartable pipelines.

---

## Phase 7 — Validate step and batch gates

**Goal:** turn raw events into staged and quarantined rows and enforce batch-level gates.

**Files**
`src/cdc_pipeline/quality/{__init__,gates}.py`, `src/cdc_pipeline/alerts.py`, `pipeline/steps.py`
(add `validate`), `cli.py` (add `batch validate`), `tests/unit/test_gates.py`,
`tests/unit/test_alerts.py`, `tests/integration/test_validate_step.py`.

**Requirements**
1. Gates G2, G3, G8, G9, G10, G14 and `apply_overrides`, `blocking_failures`, `alert_failures` per
   INTERFACES §4.10 and DESIGN §8.1. G8/G9 pass (with message "below minimum events") when the
   entity has fewer than `min_events_for_ratio_checks` events. G10/G14 are implemented now and used
   by `audit` in Phase 9.
2. `validate` per DESIGN §12.2: reference time = `batch.started_at`; counts per DESIGN §5.2;
   writes all three staging tables and quarantine with `replace_batch_rows` (even when blocking);
   stores `gate_results`, `contract_versions`, `max_source_ts`; BLOCK → status BLOCKED with
   `error_message`, `emit_alert(severity="CRITICAL")`, then raise `GateBlockedError`.
3. `--allow-gates ""` means no overrides; `--allow-gates G2` → exit 2 (ValueError).
4. `alerts.emit_alert` per INTERFACES §4.24 (webhook via `urllib`, 5 s timeout; failures are
   logged and swallowed).

**Tests**
- `test_gates`: each gate at, just below and just above its threshold; min-events rule; override
  turns a failed G9 into ALERT with `overridden=True`; overriding G2 raises `ValueError`.
- `test_alerts`: log line has `"alert": true`, `code`, `severity`; webhook stub (local
  `http.server`) receives JSON; an unreachable webhook does not raise.
- `test_validate_step` (use `tests/builders.py` + FakeEventSource + DuckDB): a mixed batch of 30
  events (valid c/u/d/r for each entity, 1 tombstone, 1 malformed JSON, 2 bad rows) → exact
  `events_*` counters, staging rows typed correctly, quarantine rows with expected
  `violation_rules`; schema drift event → BLOCKED, `GateBlockedError`, quarantine contains the event
  with `UNKNOWN_COLUMN`; 25 events with 10 % bad → BLOCKED by G8; same with `allow_gates={"G8"}` →
  STAGED and gate stored as overridden; 30 order events with 20 deletes → BLOCKED by G9; re-running
  validate on STAGED rewrites identical rows; wrong status → `BatchStateError`.

**Manual checks**
- With the stack running and some traffic (`--bad-rate 0.05`): `cdc batch start`, `extract`,
  `validate`; inspect `quarantine_events` by `violation_rules`; compare with the generator manifest.

**Done when**
- Validate produces correct staging/quarantine data and blocks exactly when gates say so.

**Concepts to explain**
1. The "write" in write-audit-publish: staging isolated from consumers.
2. Row-level vs batch-level quality and why a high quarantine rate is a systemic signal.
3. Break-glass overrides and keeping them auditable.

---

## Phase 8 — SCD2 and fact transforms (pure)

**Goal:** pure, fully tested functions that compute SCD2 and fact changes for one batch.

**Files**
`src/cdc_pipeline/transform/{__init__,hashing,scd2,facts}.py`, `tests/unit/test_hashing.py`,
`tests/unit/test_scd2.py`, `tests/unit/test_facts.py`, `tests/unit/test_scd2_properties.py`.

**Requirements**
1. `hashing.py`, `scd2.py`, `facts.py` exactly INTERFACES §4.12–§4.14 and DESIGN §9.1, §10.1.
2. Input rows are stg rows (dicts with stg column names, typed values); output rows contain exactly
   the target table's columns.
3. No I/O, no clock calls: `loaded_at` is a parameter.

**Tests**
- `test_hashing`: `row_hash` ignores columns not listed; Decimal `20` vs `20.00` hash equal;
  datetime with different tz but same instant hash equal; `surrogate_key` deterministic, positive,
  < 2^63, differs by entity/key/lsn.
- `test_scd2`: **the DESIGN §9.3 worked example verbatim** — every column of all five output rows and
  counters `applied=4, stale=2, no_change=2, unknown_delete=0`; replaying the same events against the
  "after" state → empty ChangeSet, all stale; first snapshot version gets `EPOCH_START`; first `c`
  gets `event_ts`; re-snapshot with unchanged values → no_change; re-snapshot with changed values →
  new version from `max(updated_at, cur.valid_from)`; delete of unknown key; double delete; re-create
  after delete; clamp when `event_ts < cur.valid_from`; two keys in one batch are independent.
- `test_facts`: new order → NULL sks, `order_placed_at = event_ts`; status update keeps placed_at;
  quantity change recomputes `order_amount` from existing `unit_price`; `customer_id` change resets
  `customer_sk`; `product_id` change resets `product_sk` and `unit_price`; delete; delete unknown;
  stale event; touch-only → no_change.
- `test_scd2_properties`: 200 random sequences (seeded `random.Random`) of c/u/d/r events for 5 keys,
  applied in random batch splits → for each key exactly one current row, intervals contiguous and
  non-negative, last `valid_to = OPEN_END`; applying all events in one batch or split across batches
  gives identical rows except `created_batch_id`/`closed_batch_id`/`loaded_at`.

**Manual checks**
- Read `test_scd2.py`'s worked-example test aloud against DESIGN §9.3 and confirm every row matches.

**Done when**
- All transform tests pass, including the property test; coverage of `transform/` ≥ 95 %
  (`pytest --cov` optional; otherwise review branches manually).

**Concepts to explain**
1. SCD types 1, 2 and 3, and when type 2 is worth its cost.
2. Natural vs surrogate keys, and why deterministic hashed surrogate keys make replays safe.
3. Using a monotonic source sequence (LSN) for ordering and idempotency.

---

## Phase 9 — Audit, publish, commit, marts — full batch

**Goal:** one command runs a complete write-audit-publish batch on DuckDB with recovery.

**Files**
`src/cdc_pipeline/quality/audits.py`, `src/cdc_pipeline/marts.py`,
`warehouse/sql_templates.py` (add `RESOLVE_CUSTOMER_SK`, `RESOLVE_PRODUCT_SK`, `MARK_PUBLISHED`,
`MART_REVENUE_SELECT`, `AUDIT_RECONCILIATION`, `AUDIT_DUPLICATE_OFFSETS`, `AUDIT_ORPHAN_ORDERS`),
`pipeline/steps.py` (add `audit`, `publish`, `run_batch`; finish `commit_offsets`), `cli.py` (add
`batch audit|publish`, `run-batch`, `build-marts`), `Makefile` (add `run-batch`),
`tests/integration/test_audit_step.py`, `tests/integration/test_publish_step.py`,
`tests/integration/test_run_batch.py`, `tests/integration/test_recovery.py`,
`tests/integration/test_marts.py`.

**Requirements**
1. SQL exactly as DESIGN §8.3 (invariants, audits, `MARK_PUBLISHED`), §10.2 and §10.3.
2. `audit` runs G11, G12, G13, G10 (history = last 10 COMMITTED non-empty batches), G14; ALERT
   failures → `emit_alert(severity="WARNING")`; BLOCK failures → BLOCKED, CRITICAL alert,
   `GateBlockedError`.
3. `publish` per DESIGN §12.2 "Publish detail"; one `now` for `loaded_at` and `published_at`;
   invariant failure → BLOCKED, CRITICAL alert, `GateBlockedError`.
4. `run_batch` per INTERFACES §4.23; returns the record; EMPTY returns without error.

**Tests**
- `test_audit_step`: clean batch → AUDITED; delete one stg row behind the pipeline's back → G11
  BLOCK; duplicate a stg row → G12 BLOCK; orphan order → ALERT emitted, still AUDITED; volume spike
  with enough history → ALERT; old `max_source_ts` → G14 ALERT.
- `test_publish_step`: DESIGN §9.3 example end to end through Fake source → dim rows equal the
  "after" table; order 9001 resolves to sk(42,2050), `unit_price 20.00`, `order_amount 60.00`;
  publish twice → second is a no-op; monkeypatch `compute_scd2_changes` to return two current rows →
  `InvariantViolationError` → batch BLOCKED, dims unchanged, exit code 3 via CLI.
- `test_run_batch`: snapshot then changes across 3 batches → expected dims/fact/mart; feeding the
  same events again in a new batch (reset fake committed offsets) → every table identical
  (compare full sorted contents); EMPTY batch → status EMPTY, no rows written.
- `test_recovery`: fail on `commit` → status PUBLISHED; next `run_batch` recovers (commits), new
  batch reads only new events, no duplicates; fail inside validate → next run ABANDONs and
  reprocesses the same offsets; late-arriving customer (order in batch 1, customer in batch 2) →
  NULL sk then resolved; out-of-order dim change (customer change with earlier timestamp in a later
  batch) → fact re-pointed.
- `test_marts`: revenue only for paid/shipped, non-deleted; tier `unknown` for unresolved; mart
  unaffected by later customer deletion; `orders_missing_price` counted.

**Manual checks**
- Stack running: `make seed register`, `cdc init-warehouse`, `make generate ARGS="--duration 120
  --bad-rate 0.03" &`, then `cdc run-batch` several times.
- `cdc query "SELECT status, count(*) FROM batch_metadata GROUP BY 1"`;
  `cdc query "SELECT * FROM dim_customer_scd2 WHERE customer_id = 1 ORDER BY valid_from"`;
  `cdc query "SELECT * FROM mart_revenue_by_tier_daily ORDER BY 1, 2"`.
- Run `make generate ARGS="--scenario schema_drift --duration 10"` then `cdc run-batch` → exit 3;
  add `contracts/customers/v2.yaml` (DESIGN §7.7), set v1 deprecated, `cdc run-batch` → COMMITTED.

**Done when**
- A full batch runs from Kafka to mart on DuckDB; replay and crash tests prove no loss/duplication.

**Concepts to explain**
1. Write-audit-publish end to end, and where each guarantee comes from (DESIGN §11.2).
2. Point-in-time joins and late-arriving dimensions.
3. Invariants checked inside the transaction vs checks after the fact.

---

## Phase 10 — Airflow orchestration, monitoring, alerts

**Goal:** Airflow runs the batch every 5 minutes; monitoring and housekeeping run on schedule.

**Files**
`docker/airflow/Dockerfile`, `docker/airflow/entrypoint.sh`, `docker-compose.yml` (add `airflow-db`,
`airflow`), `dags/{cdc_load,cdc_monitor,cdc_housekeeping}.py`, `src/cdc_pipeline/monitor.py`,
`src/cdc_pipeline/housekeeping.py`, `warehouse/sql_templates.py` (add `MONITOR_UNRESOLVED_KEYS`,
`MONITOR_QUARANTINE_24H`, `PURGE_STAGING_TEMPLATE`), `cli.py` (add `monitor`, `housekeeping`),
`Makefile` (add `dag-check`, `airflow-logs`, `trigger`), `tests/unit/test_monitor.py`,
`tests/integration/test_housekeeping.py`, `tests/unit/test_dag_files.py`,
`tests/e2e/test_airflow.py`.

**Requirements**
1. Dockerfile: `FROM apache/airflow:3.0.6-python3.11`; as user `airflow`: `python -m venv
   /opt/cdc-venv`, install `requirements.txt`, copy `pyproject.toml` + `src/` to `/opt/cdc` and
   `pip install -e /opt/cdc --no-deps` into the venv. No packages added to Airflow's own environment.
2. `entrypoint.sh`: `airflow db migrate`; `airflow pools set warehouse_pool 1 "single warehouse
   writer"`; `exec airflow standalone`.
3. Compose per DESIGN §2.4 (airflow-db, airflow): `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` to
   airflow-db, `AIRFLOW__CORE__EXECUTOR=LocalExecutor`, `AIRFLOW__CORE__LOAD_EXAMPLES=False`,
   `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=True`, `env_file: .env` plus the container
   overrides of INTERFACES §5; mounts `./dags:/opt/airflow/dags`, `./src:/opt/cdc/src`,
   `./contracts:/opt/cdc/contracts`, `./data:/data`.
4. DAGs exactly DESIGN §15 (ids, schedules, task ids, commands, retries, delays, timeouts,
   `skip_on_exit_code=99`, pool, `on_failure_callback` with stdlib only).
5. `monitor.py` per INTERFACES §4.24 and DESIGN §8.1 (M1–M6); `cdc monitor` emits one alert per
   failed check. `housekeeping.purge_staging` per DESIGN §5.1 retention.

**Tests**
- `test_monitor`: each M-check passes and fails at its threshold; M1 with no successful batch ever →
  fails; M4 with `error="connection refused"` → fails with message; `run_monitor` returns six
  results and survives one check raising.
- `test_housekeeping`: staging rows of COMMITTED batches older than retention are deleted; rows of
  recent or in-flight batches are kept; raw and quarantine untouched.
- `test_dag_files`: parse each DAG file with `ast` (Airflow is not installed in the dev venv): DAG
  ids, schedules, task ids in order, retries per task, every `bash_command` starts with
  `/opt/cdc-venv/bin/cdc` and its subcommand exists in `cli.build_parser()`; `extract` has
  `skip_on_exit_code=99`.
- `test_airflow` (e2e): `docker compose exec airflow airflow dags list-import-errors` is empty;
  `airflow dags test cdc_load` finishes with every task success or skipped.

**Manual checks**
- `make up`; open http://localhost:8080; unpause `cdc_load`, `cdc_monitor`, `cdc_housekeeping`.
- Run `make generate ARGS="--duration 900 --rate 3 --bad-rate 0.02"`; watch three successful runs.
- Stop traffic: runs succeed with `extract` skipped.
- Scenario `mass_delete` → `validate` fails red; set Variable `cdc_allow_gates=G9`, clear the run →
  green; delete the variable.
- `docker compose stop connect` for 20 minutes → `cdc_monitor` red (M1/M4); start it again → green.

**Done when**
- DAGs import cleanly, run on schedule, block/skip/retry as designed; monitoring alerts fire.

**Concepts to explain**
1. Idempotent tasks and why retries are safe only because of them.
2. Concurrency control with `max_active_runs` and pools.
3. Skips vs failures in Airflow and how `skip_on_exit_code` propagates.

---

## Phase 11 — BigQuery adapter

**Goal:** the same pipeline loads into BigQuery with batch load jobs and transactional publish.

**Files**
`src/cdc_pipeline/warehouse/bigquery_adapter.py`, `warehouse/factory.py` (enable bigquery),
`tests/unit/test_bigquery_adapter.py`, `tests/unit/golden/publish_script.sql`,
`tests/integration/test_adapter_contract.py` (add the `bigquery` backend param, marker `bigquery`),
`docs/RUNBOOK.md` (section "BigQuery setup").

**Requirements**
1. Everything in INTERFACES §4.19 and §6.2 and DESIGN §13.3.
2. Create the dataset if missing; create tables with partitioning/clustering from `TableSchema`.
3. `insert_rows` uses `load_table_from_json` with explicit schema and waits for the job; never
   `insert_rows_json` (streaming).
4. Live tests use dataset `cdc_test_<random6>` and delete it afterwards; run only when
   `RUN_BQ_TESTS=1` and `BQ_PROJECT` is set.
5. RUNBOOK: create project with billing and a budget alert, enable BigQuery API, service account with
   roles `BigQuery Data Editor` + `BigQuery Job User` on the project, key JSON in `credentials/`
   (git-ignored), env vars to set, how to verify DML works (sandbox limitation).

**Tests**
- `test_bigquery_adapter` (unit, mocked `bigquery.Client`): `to_bq_schema` types and modes for every
  table; `to_query_parameter` for each Python type and `ValueError` for None; `build_publish_script`
  equals the golden file; `INVARIANT_FAILED:P1_customer` error → `InvariantViolationError(["P1_customer"])`;
  `qualify` backticks; `insert_rows` calls `load_table_from_json` with `WRITE_APPEND`.
- `test_adapter_contract[bigquery]` (live, opt-in): the whole Phase 5 suite passes.

**Manual checks**
- Follow RUNBOOK setup; `WAREHOUSE_BACKEND=bigquery cdc init-warehouse`; run `cdc run-batch` with
  traffic; in the console see the tables, partitions, and in job history **load** jobs plus one
  script job per publish; check bytes billed of a publish script.

**Done when**
- Unit tests pass in CI; the live suite and a manual run pass once against a real project, with the
  outcome recorded in DECISIONS.md.

**Concepts to explain**
1. BigQuery load jobs vs streaming inserts vs Storage Write API (cost, quotas, visibility).
2. Multi-statement transactions and how the publish script rolls back.
3. Partitioning and clustering, and how they reduce bytes scanned.

---

## Phase 12 — Replay, metrics, reconciliation, chaos, docs

**Goal:** prove the guarantees with replay, reconciliation and chaos tests, and measure the system.

**Files**
`src/cdc_pipeline/{rebuild,metrics,reconcile}.py`, `cli.py` (add `rebuild-history`, `metrics`,
`reconcile`), `tests/integration/test_rebuild.py`, `tests/integration/test_metrics.py`,
`tests/unit/test_reconcile.py`, `tests/e2e/test_full_pipeline.py`, `tests/e2e/test_chaos.py`,
`docs/RUNBOOK.md` (complete), `docs/RESULTS.md`, `README.md` (final).

**Requirements**
1. `rebuild_history` per DESIGN §14.4; `compute_metrics`/`format_report` per DESIGN §17 and
   INTERFACES §4.24; `reconcile_entity` and the pure helper `compare_rows` per DESIGN §14.3 and
   INTERFACES §4.24.
2. Chaos procedures (scripted in `test_chaos.py` with `docker compose stop/start`, each followed by
   `cdc reconcile`): (a) stop Kafka during extract; (b) stop connect for 5 minutes under traffic;
   (c) kill the airflow container during publish; (d) make commit fail once (stop Kafka right after
   publish). Each must end with reconcile OK and no duplicate versions.
3. RUNBOOK sections: start/stop, register connector, re-snapshot procedure, schema drift procedure,
   overriding gates, unblocking after invariant failure, rebuild, chaos procedures with
   `--fault-cleared-at`, BigQuery setup.
4. RESULTS.md: tables for latency p50/p95, throughput, quarantine rate, recovery times per chaos
   scenario, each with the command used, the date, machine specs, and the raw `cdc metrics --format
   markdown` output. Empty cells say "not measured yet". No invented numbers.

**Tests**
- `test_rebuild`: after 5 incremental batches (with deletes, late dims, duplicates), `rebuild_history`
  produces dims and fact identical to the incremental result on every column; refuses while a batch
  is in flight.
- `test_metrics`: synthetic `batch_metadata` + stg rows → exact p50/p95, throughput, quarantine rate,
  recovery time; `format_report` markdown snapshot.
- `test_reconcile`: `compare_rows` finds missing, extra and mismatched keys; pending-quarantine keys
  are excluded and counted.
- `test_full_pipeline` (e2e): clean stack → seed → register → generate 5 min with bad data → wait for
  Airflow runs → `cdc reconcile` OK; quarantine count equals manifest bad-row count (± events whose
  key was later fixed).
- `test_chaos` (e2e): the four scenarios of requirement 2.

**Manual checks**
- Run each chaos procedure from the RUNBOOK by hand once, timing it; run `cdc metrics --since-hours 2
  --fault-cleared-at <T>`; paste outputs into RESULTS.md.
- Walk through the README quickstart on a fresh clone.

**Done when**
- Rebuild equals incremental; reconcile is clean after every chaos scenario; RESULTS.md contains
  only measured numbers; README explains the project in five minutes.

**Concepts to explain**
1. Replayability: raw landing data plus deterministic transforms make full rebuilds possible.
2. SLIs for data pipelines: freshness, end-to-end latency, quarantine rate, recovery time.
3. Chaos testing and reconciliation as proof of "no loss, no duplication".
