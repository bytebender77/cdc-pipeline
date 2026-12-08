# DESIGN — cdc-pipeline

Names of tables, columns, functions, files and env vars are defined in [INTERFACES.md](INTERFACES.md).
Build order is in [BUILD_PLAN.md](BUILD_PLAN.md).

---

## 1. Goal, scope, non-goals

**Goal.** Show, end to end and explainably, how a data platform moves operational changes into an
analytical warehouse **without losing, duplicating or corrupting data**, while keeping full history.

**In scope**
- PostgreSQL 16 source with three tables (`customers`, `products`, `orders`), logical replication.
- Debezium PostgreSQL connector (pgoutput) → Kafka (one topic per table).
- Airflow 3 DAG that runs the write-audit-publish (WAP) pattern on bounded Kafka offset ranges.
- Versioned YAML data contracts; row-level quarantine; batch-level BLOCK gates; post-merge invariants.
- Warehouse behind an adapter: DuckDB (local, tests) and BigQuery (prod, batch load jobs).
- SCD Type 2 dimensions (`dim_customer_scd2`, `dim_product_scd2`), a current-state fact
  (`fact_orders`) with point-in-time surrogate keys, one mart (`mart_revenue_by_tier_daily`).
- Traffic generator with bad-data injection and failure scenarios; monitoring, metrics, runbook.

**Non-goals** (each is discussed in §18 as "what would change")
- Sub-minute latency or streaming inserts.
- Avro/Protobuf + Schema Registry.
- Automatic warehouse DDL evolution from contracts (schema changes are a reviewed, manual step).
- Multi-node Kafka, Kubernetes, Terraform, Prometheus/Grafana, OpenLineage.
- Reprocessing quarantined events (fix at source; the source then emits a new change).
- Business-rule state machines (e.g. "status may not go shipped → placed").
- Running two loaders concurrently against the same warehouse.

---

## 2. Architecture

### 2.1 Diagram

```mermaid
flowchart LR
    gen["Traffic generator<br/>cdc seed / cdc generate"] -->|INSERT / UPDATE / DELETE| pg[("PostgreSQL 16<br/>db shop<br/>wal_level=logical")]
    pg -->|"pgoutput, slot cdc_slot,<br/>publication cdc_publication"| dbz["Debezium PostgresConnector<br/>on Kafka Connect"]
    dbz --> k[("Kafka (KRaft)<br/>cdc.public.customers<br/>cdc.public.products<br/>cdc.public.orders")]
    subgraph AF["Airflow DAG cdc_load (every 5 min)"]
        s[start_batch] --> e[extract] --> v[validate] --> a[audit] --> p[publish] --> c[commit_offsets] --> m[build_marts]
    end
    k -->|"bounded read [start,end) via assign()"| e
    c -->|"commit end offsets"| k
    contracts[["contracts/&lt;entity&gt;/vN.yaml"]] --> v
    subgraph WH["Warehouse (DuckDB | BigQuery)"]
        raw[(raw_cdc_events)]
        stg[(stg_customers<br/>stg_products<br/>stg_orders)]
        q[(quarantine_events)]
        bm[(batch_metadata)]
        dims[(dim_customer_scd2<br/>dim_product_scd2)]
        fact[(fact_orders)]
        mart[(mart_revenue_by_tier_daily)]
    end
    s --> bm
    e --> raw
    v --> stg
    v --> q
    p --> dims
    p --> fact
    m --> mart
```

### 2.2 Data flow, step by step

1. The generator changes rows in Postgres. A trigger keeps `updated_at` current.
2. Postgres writes the change to the WAL. Debezium reads it through replication slot `cdc_slot`
   (pgoutput plugin, publication `cdc_publication`) and produces one JSON message per row change to
   `cdc.public.<table>`, keyed by primary key (so all changes of one row land in one partition, in order).
3. Every 5 minutes Airflow runs `cdc_load`:
   1. **start_batch** — runs recovery (§11.3), then for every partition of the three topics plans an
      offset range `[committed, min(high_watermark, committed + MAX_EVENTS_PER_PARTITION))`, creates a
      `batch_metadata` row (`STARTED`, or `EMPTY` if all ranges are empty) and prints the `batch_id`.
   2. **extract** — reads exactly those ranges with `assign()` and writes every message verbatim to
      `raw_cdc_events` (status `EXTRACTED`). Nothing is committed to Kafka.
   3. **validate** — normalises each Debezium envelope, validates it against the active contract,
      writes valid rows to `stg_<entity>` and invalid ones to `quarantine_events`, then evaluates the
      batch gates (schema, quarantine rate, mass delete). Pass → `STAGED`; fail → `BLOCKED`.
   4. **audit** — reconciles counts, checks staging uniqueness, flags orphan orders, volume spikes and
      source lag. Pass → `AUDITED`.
   5. **publish** — computes SCD2 and fact changes in Python, then in **one warehouse transaction**
      upserts them, re-resolves point-in-time keys, marks the batch `PUBLISHED`, and runs invariant
      checks; any violation rolls everything back.
   6. **commit_offsets** — commits each range's `end_offset` for consumer group
      `cdc-warehouse-loader` (status `COMMITTED`).
   7. **build_marts** — rebuilds `mart_revenue_by_tier_daily`.
4. `cdc_monitor` (every 15 min) checks freshness, consumer lag, connector health, replication slot
   lag, unresolved fact keys and 24 h quarantine rate, and raises alerts.

### 2.3 Batch state machine

```mermaid
stateDiagram-v2
    [*] --> STARTED: start_batch (events planned)
    [*] --> EMPTY: start_batch (nothing to read)
    STARTED --> EXTRACTED: extract
    EXTRACTED --> STAGED: validate (gates pass)
    STAGED --> AUDITED: audit (gates pass)
    AUDITED --> PUBLISHED: publish (txn commit)
    PUBLISHED --> COMMITTED: commit_offsets
    STARTED --> BLOCKED
    EXTRACTED --> BLOCKED: BLOCK gate
    STAGED --> BLOCKED: BLOCK gate
    AUDITED --> BLOCKED: invariant failed (rolled back)
    STARTED --> ABANDONED: recovery
    EXTRACTED --> ABANDONED: recovery
    STAGED --> ABANDONED: recovery
    AUDITED --> ABANDONED: recovery
    COMMITTED --> [*]
    EMPTY --> [*]
    BLOCKED --> [*]
    ABANDONED --> [*]
```
Statuses record **progress**, not errors. An unexpected exception leaves the status where it was so
the same step can be retried. Re-running a step on its own output status is allowed and idempotent.

### 2.4 Local runtime (`docker-compose.yml`)

| Service | Image | Host port | Notes |
|---|---|---|---|
| postgres | `postgres:16.4` | 5433→5432 | `command: postgres -c wal_level=logical -c max_replication_slots=4 -c max_wal_senders=4`; init scripts from `postgres/init/`; volume `pg_data` |
| kafka | `apache/kafka:3.8.0` | 9094 | KRaft single node; listeners `PLAINTEXT://:9092` (internal, advertised `kafka:9092`), `CONTROLLER://:9093`, `EXTERNAL://:9094` (advertised `localhost:9094`); `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`; all replication factors 1 |
| connect | `quay.io/debezium/connect:2.7.3.Final` | 8083 | `BOOTSTRAP_SERVERS=kafka:9092`, `GROUP_ID=cdc-connect`, `CONFIG_STORAGE_TOPIC=_connect_configs`, `OFFSET_STORAGE_TOPIC=_connect_offsets`, `STATUS_STORAGE_TOPIC=_connect_status`, replication factors 1 |
| airflow-db | `postgres:16.4` | none | Airflow metadata DB `airflow` |
| airflow | built from `docker/airflow/Dockerfile` | 8080 | `airflow standalone`, LocalExecutor, `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=True` (local only), mounts `./dags`, `./src`, `./contracts`, `./data:/data` |

The Airflow image creates a **separate virtualenv** `/opt/cdc-venv` with `requirements.txt` and an
editable install of `cdc_pipeline`; DAG tasks call `/opt/cdc-venv/bin/cdc`. Airflow's own dependency
constraints therefore never conflict with ours. Docker Desktop needs ~6 GB RAM.

---

## 3. Source database

`postgres/init/01_schema.sql` (runs as superuser, database `shop`):

| Table | Columns |
|---|---|
| customers | `customer_id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY`, `name TEXT`, `email TEXT`, `city TEXT`, `tier TEXT`, `updated_at TIMESTAMPTZ NOT NULL DEFAULT now()` |
| products | `product_id BIGINT … PRIMARY KEY`, `name TEXT`, `category TEXT`, `price NUMERIC(10,2)`, `updated_at TIMESTAMPTZ NOT NULL DEFAULT now()` |
| orders | `order_id BIGINT … PRIMARY KEY`, `customer_id BIGINT`, `product_id BIGINT`, `quantity INTEGER`, `status TEXT`, `updated_at TIMESTAMPTZ NOT NULL DEFAULT now()` |

- **Deliberately loose:** no foreign keys, no CHECK constraints, nullable attributes. This models a
  legacy OLTP app and lets the generator inject bad data and orphan orders. The contract is the
  enforcement point.
- Trigger `set_updated_at()` `BEFORE UPDATE` on each table: if `NEW.updated_at IS NOT DISTINCT FROM
  OLD.updated_at` then `NEW.updated_at := now()` (lets the generator inject a future `updated_at`).
- `ALTER TABLE … REPLICA IDENTITY FULL` on all three tables (§4.5).
- Tables are owned by role `app` (so the generator's schema-drift scenario can `ALTER TABLE`).

`postgres/init/02_roles.sh` (reads `SOURCE_DB_PASSWORD`, `DEBEZIUM_DB_PASSWORD` from env):
role `app` (LOGIN, owner of the tables, member of `pg_monitor` so `cdc monitor` can read
`pg_replication_slots` and `pg_current_wal_lsn()`), role `debezium` (LOGIN REPLICATION, `SELECT` on
the three tables, `CONNECT` on `shop`), and `CREATE PUBLICATION cdc_publication FOR TABLE customers, products,
orders` as superuser — so Debezium needs no ownership rights (`publication.autocreate.mode=disabled`).

---

## 4. Debezium and Kafka

### 4.1 Connector configuration (`debezium/postgres-connector.json`)

The file holds only the `config` object; `cdc connector register` substitutes `${VAR}` from env and
`PUT`s it to `/connectors/${CONNECTOR_NAME}/config` (idempotent create-or-update).

| Key | Value | Why |
|---|---|---|
| connector.class | `io.debezium.connector.postgresql.PostgresConnector` | |
| tasks.max | `1` | Postgres connector is single-task |
| database.hostname / port / dbname | `postgres` / `5432` / `shop` | docker network |
| database.user / password | `${DEBEZIUM_DB_USER}` / `${DEBEZIUM_DB_PASSWORD}` | no secrets in git |
| topic.prefix | `cdc` | topic = `cdc.<schema>.<table>` |
| plugin.name | `pgoutput` | built into Postgres 10+; no extension to install |
| slot.name | `cdc_slot` | must equal `REPLICATION_SLOT_NAME` |
| publication.name | `cdc_publication` | created by init script |
| publication.autocreate.mode | `disabled` | least privilege |
| table.include.list | `public.customers,public.products,public.orders` | |
| snapshot.mode | `initial` | §4.2 |
| decimal.handling.mode | `string` | `price` arrives as `"19.99"`, no float rounding, no base64 bytes |
| tombstones.on.delete | `false` | we do not use log compaction; a delete is one event |
| heartbeat.interval.ms | `10000` | keeps the slot's confirmed LSN moving (§16, WAL growth) |
| key.converter / value.converter | `org.apache.kafka.connect.json.JsonConverter` | |
| key.converter.schemas.enable / value.converter.schemas.enable | `false` | payload only; types come from contracts |
| topic.creation.default.partitions | `3` | exercises multi-partition offset handling |
| topic.creation.default.replication.factor | `1` | single broker |
| topic.creation.default.cleanup.policy | `delete` | |
| topic.creation.default.retention.ms | `-1` | local: keep forever so replay is always possible |

### 4.2 Snapshot mode

`initial`: on first start (no stored connector offsets) Debezium takes a consistent snapshot of the
three tables, emitting `op="r"` events that all share the snapshot's LSN, then streams changes from
that LSN. On restart it resumes from its stored offset — no new snapshot. Alternatives: `no_data`
(stream only, loses existing rows), `when_needed` (re-snapshot if offsets are invalid), and
incremental snapshots via a signal table (§18). Seed data **before** registering the connector so the
snapshot path is exercised.

### 4.3 Topics

| Topic | Key | Partitions | Producer |
|---|---|---|---|
| `cdc.public.customers` | `{"customer_id": n}` | 3 | Debezium |
| `cdc.public.products` | `{"product_id": n}` | 3 | Debezium |
| `cdc.public.orders` | `{"order_id": n}` | 3 | Debezium |
| `__debezium-heartbeat.cdc` | — | 3 | Debezium heartbeats (not consumed) |
| `_connect_configs`, `_connect_offsets`, `_connect_status` | — | — | Kafka Connect internals |

Consumer group `cdc-warehouse-loader` is used **only for offset storage**: the loader never
`subscribe()`s, it `assign()`s explicit partitions and offsets, so there are no rebalances.

### 4.4 Event envelope

Value (with `schemas.enable=false`) for an update of customer 42:

```json
{
  "before": {"customer_id": 42, "name": "Asha Rao", "email": "asha@example.com", "city": "Mumbai",
             "tier": "silver", "updated_at": "2026-12-09T10:00:00.000000Z"},
  "after":  {"customer_id": 42, "name": "Asha Rao", "email": "asha@example.com", "city": "Mumbai",
             "tier": "gold", "updated_at": "2026-12-09T10:05:00.000000Z"},
  "source": {"version": "2.7.3.Final", "connector": "postgresql", "name": "cdc",
             "ts_ms": 1796810700000, "snapshot": "false", "db": "shop",
             "sequence": "[\"2040\",\"2050\"]", "schema": "public", "table": "customers",
             "txId": 771, "lsn": 2050, "xmin": null},
  "op": "u",
  "ts_ms": 1796810700412,
  "transaction": null
}
```
(LSNs in this document are small illustrative integers; real ones are large.)

Fields we use:

| Field | Use |
|---|---|
| `op` | `c` create, `u` update, `d` delete, `r` snapshot read |
| `after` | row image for c/u/r (validated against the contract) |
| `before` | row image for d (only the primary key is validated); full image thanks to REPLICA IDENTITY FULL |
| `source.lsn` | position of this change in the WAL → **ordering and idempotency key** (`source_lsn`) |
| `source.ts_ms` | commit time in the source → `source_ts`, and event time for c/u/d |
| `source.table` | sanity only; entity is derived from the topic |
| `ts_ms` (top level) | time Debezium processed the event; not used for business logic |

Types on the wire: integers → JSON numbers; `NUMERIC` → string (`decimal.handling.mode=string`);
`TIMESTAMPTZ` → ISO-8601 string in UTC (`io.debezium.time.ZonedTimestamp`); text → string.

### 4.5 Replica identity

By default Postgres logs only the primary key of the old row, so Debezium's `before` would contain
only `customer_id` for updates and deletes. `REPLICA IDENTITY FULL` logs the entire old row: `before`
is complete, which helps debugging and auditing deletes. Cost: more WAL per update/delete — fine at
this scale; at large scale use `DEFAULT` and rely on the warehouse's last known state, which this
design already does for deletes (§9).

### 4.6 Serialization

JSON without embedded schemas: human-readable in `kafka-console-consumer`, no Schema Registry to run,
and the contracts give strict types. Trade-off: larger messages and no producer-side compatibility
enforcement (§18).

### 4.7 Delivery semantics we rely on

- Debezium is **at-least-once**: after a crash or restart it may re-send events since its last
  flushed offset. Duplicates have the **same `source.lsn`**.
- Kafka preserves order **within a partition**; all events for one primary key share a partition.
- Nothing is ordered **across** topics or partitions (an order may arrive before its customer).

---

## 5. Warehouse model

### 5.1 Layers

| Layer | Tables | Write pattern | Purpose |
|---|---|---|---|
| Landing | `raw_cdc_events` | append per batch (delete-by-batch on retry) | exact copy of what Kafka delivered; replay source |
| Control | `batch_metadata` | one row per batch, updated per step | state machine, offsets, counters, gate results |
| Staging | `stg_customers`, `stg_products`, `stg_orders` | per batch | typed, contract-valid events |
| Rejects | `quarantine_events` | per batch | invalid events with reasons |
| History | `dim_customer_scd2`, `dim_product_scd2` | upsert by surrogate key in publish txn | full SCD2 history |
| Fact | `fact_orders` | upsert by `order_id` in publish txn | one row per order, current state |
| Mart | `mart_revenue_by_tier_daily` | full rebuild | reporting |

No table has enforced primary keys (§13.1). Exact DDL: INTERFACES §6.1.

### 5.2 Tables, columns, types, purpose

**raw_cdc_events** — logical key (batch_id, kafka_topic, kafka_partition, kafka_offset)

| Column | Type | Purpose |
|---|---|---|
| batch_id | string | batch that read the message |
| kafka_topic | string | source topic |
| kafka_partition | int | partition |
| kafka_offset | int | offset within partition |
| kafka_timestamp | timestamp, null | Kafka message timestamp |
| message_key | string, null | key JSON text |
| message_value | string, null | value JSON text; NULL = tombstone |
| extracted_at | timestamp | when extract wrote it |

**quarantine_events** — logical key (batch_id, kafka_topic, kafka_partition, kafka_offset)

| Column | Type | Purpose |
|---|---|---|
| batch_id, kafka_topic, kafka_partition, kafka_offset | | event coordinates |
| entity | string, null | from topic |
| source_op | string, null | `op` if parseable |
| primary_key_value | string, null | raw PK value as text (may be invalid) |
| source_lsn | int, null | if parseable |
| contract_version | int, null | contract used (NULL for envelope errors) |
| violation_rules | string | sorted distinct rule names, comma-joined, e.g. `NOT_NULL,REGEX` |
| violations | string | JSON array of `{rule, level, column, message}` |
| message_value | string, null | original JSON |
| quarantined_at | timestamp | |

**batch_metadata** — logical key (batch_id)

| Column | Type | Purpose |
|---|---|---|
| batch_id | string | see INTERFACES §3.2 |
| status | string | BatchStatus |
| triggered_by | string | Airflow `run_id` or `cli` |
| started_at / updated_at | timestamp | creation / last change |
| finished_at | timestamp, null | set on entering a terminal status |
| published_at / committed_at | timestamp, null | publish txn time / Kafka commit time |
| offset_ranges | string (JSON) | list of `{topic, partition, start_offset, end_offset}` |
| contract_versions | string (JSON), null | active contract versions used by validate |
| events_total | int, null | raw messages read |
| events_skipped | int, null | tombstones |
| events_staged | int, null | valid events |
| events_quarantined | int, null | invalid events (incl. envelope and schema violations) |
| events_applied | int, null | changes applied in publish |
| events_noop | int, null | stale + no-change + unknown-delete |
| max_source_ts | timestamp, null | newest `source_ts` among staged events |
| gate_results | string (JSON) | all GateResults of this batch |
| step_durations_ms | string (JSON) | e.g. `{"extract": 812, "validate": 240}` |
| error_message | string, null | reason for BLOCKED / ABANDONED |

**stg_customers / stg_products / stg_orders** — logical key (batch_id, kafka_topic, kafka_partition, kafka_offset)

| Column | Type | Purpose |
|---|---|---|
| batch_id, kafka_topic, kafka_partition, kafka_offset | | event coordinates |
| source_op | string | c/u/d/r |
| source_lsn | int | ordering + idempotency |
| source_ts | timestamp | commit time |
| event_ts | timestamp | business-effective time (§6.2) |
| is_snapshot | bool | op = r |
| contract_version | int | contract used |
| entity columns | typed | customers: `customer_id int, name string, email string, city string, tier string, updated_at timestamp`; products: `product_id int, name string, category string, price decimal, updated_at timestamp`; orders: `order_id int, customer_id int, product_id int, quantity int, status string, updated_at timestamp`. For `op=d` only the PK is filled. |
| staged_at | timestamp | |

**dim_customer_scd2** (and **dim_product_scd2** with `product_sk`, `product_id`, `name`, `category`, `price`) — logical key (customer_sk)

| Column | Type | Purpose |
|---|---|---|
| customer_sk | int | surrogate key = `surrogate_key("customers", customer_id, source_lsn)`; deterministic |
| customer_id | int | natural key |
| name, email, city, tier | string | tracked attributes (contract `scd2.tracked_columns`) |
| source_updated_at | timestamp, null | source `updated_at` of this version |
| valid_from | timestamp | inclusive start of validity |
| valid_to | timestamp | exclusive end; `9999-12-31 00:00:00` (`OPEN_END`) while open |
| is_current | bool | exactly one per natural key |
| is_deleted | bool | true for a deletion version |
| row_hash | string | sha256 of tracked attributes; change detection |
| source_lsn | int | LSN of the event that created the version |
| source_op | string | op that created it |
| created_batch_id | string | batch that inserted it |
| closed_batch_id | string, null | batch that closed it |
| loaded_at | timestamp | publish time of created_batch_id |

**fact_orders** — logical key (order_id)

| Column | Type | Purpose |
|---|---|---|
| order_id | int | natural key |
| customer_id, product_id | int, null | natural keys from source |
| customer_sk, product_sk | int, null | point-in-time version keys (§10.2); NULL until resolvable |
| quantity | int, null | |
| status | string, null | placed / paid / shipped / cancelled |
| unit_price | decimal, null | product price valid at `order_placed_at` |
| order_amount | decimal, null | `quantity * unit_price` |
| order_placed_at | timestamp | `event_ts` of the first event seen for the order |
| order_updated_at | timestamp | `event_ts` of the latest applied event |
| is_deleted | bool | deleted at source |
| source_lsn | int | LSN of the latest applied event |
| source_op | string | op of the latest applied event |
| batch_id | string | last batch that changed the row |
| loaded_at | timestamp | publish time of that batch |

**mart_revenue_by_tier_daily** — logical key (order_date, customer_tier)

| Column | Type | Purpose |
|---|---|---|
| order_date | date | `CAST(order_placed_at AS DATE)` (UTC) |
| customer_tier | string | tier of the customer version valid at order time, or `unknown` |
| orders_count | int | non-deleted orders with status paid or shipped |
| units_sold | int | sum of quantity |
| revenue | decimal | sum of `order_amount` (NULL amounts excluded) |
| orders_missing_price | int | orders with NULL `order_amount` |
| built_at | timestamp | build time |
| batch_id | string | latest COMMITTED batch when built |

---

## 6. Normalisation and event time

### 6.1 `envelope.normalise`

1. `message_value is None` → return `None` (tombstone; counted in `events_skipped`).
2. Parse JSON; entity from topic (`cdc.public.<entity>`).
3. Require `op ∈ {c,u,d,r}`, integer `source.lsn`, integer `source.ts_ms`, an object `after` for
   c/u/r and an object `before` for d. Any failure → `EnvelopeError` → quarantined with rule
   `ENVELOPE_INVALID` (it is a row-level problem).
4. Produce `NormalisedEvent` with `row = after` (c/u/r) or `before` (d).

### 6.2 Event time (`compute_event_ts`)

| op | event_ts | Reason |
|---|---|---|
| c, u, d | `source_ts` (commit time) | monotonic with LSN; also available for deletes |
| r | typed `updated_at` of the row | the snapshot time says nothing about when the row last changed |

The **first** SCD2 version of a key that comes from a snapshot gets `valid_from = EPOCH_START`
(1970-01-01): we do not know when that state began, so it is valid "since forever". This makes
point-in-time joins work for orders placed before the pipeline existed.

---

## 7. Data contracts

### 7.1 Purpose and versioning

A contract is the agreement between the source team and the platform about **shape** (columns,
types, nullability) and **content** (allowed values, ranges, patterns), plus the batch-level quality
thresholds and SCD2 settings for the entity. Files live at `contracts/<entity>/v<N>.yaml`. Exactly one
version per entity has `status: active`; validate always uses the active one and records the versions
in `batch_metadata.contract_versions` and every staged/quarantined row.

### 7.2 YAML schema

| Key | Type | Required | Rules |
|---|---|---|---|
| `contract_version` | int ≥ 1 | yes | must equal N in the filename |
| `entity` | `customers`\|`products`\|`orders` | yes | must equal the folder name |
| `status` | `draft`\|`active`\|`deprecated` | yes | |
| `owner` | string | yes | team or person |
| `description` | string | yes | |
| `source_table` | string | yes | `public.<entity>` |
| `primary_key` | string | yes | a column with `type: integer`, `nullable: false` |
| `columns` | list | yes | ≥ 1; names unique |
| `columns[].name` | string | yes | `^[a-z][a-z0-9_]*$` |
| `columns[].type` | `integer`\|`string`\|`decimal`\|`timestamp`\|`boolean` | yes | |
| `columns[].nullable` | bool | yes | |
| `columns[].description` | string | no | default `""` |
| `columns[].checks` | list of single-key maps | no | see below |
| `ignored_columns` | list of strings | no | columns allowed in events but dropped; disjoint from `columns` |
| `quality.max_quarantine_rate` | float 0–1 | yes | gate G8 |
| `quality.max_delete_ratio` | float 0–1 | yes | gate G9 |
| `quality.min_events_for_ratio_checks` | int ≥ 1 | yes | G8/G9 pass automatically below this |
| `scd2.tracked_columns` | list of column names | customers/products: yes; orders: forbidden | changes to these create a new version |

Every contract must contain a column `updated_at` with `type: timestamp`, `nullable: false`.

Checks (evaluated only on non-null values, after type coercion):

| Check | Value | Applies to | Passes when |
|---|---|---|---|
| `regex` | string | string | `re.fullmatch(pattern, value)` |
| `allowed_values` | list | string, integer | `value in list` |
| `min` | number | integer, decimal | `value >= min` |
| `max` | number | integer, decimal | `value <= max` |
| `max_length` | int | string | `len(value) <= max_length` |
| `not_in_future` | `{tolerance_seconds: int}` | timestamp | `value <= reference_time + tolerance` |

`reference_time` is the batch's `started_at` (deterministic on replay, §14.4).

### 7.3 Loader rules (`load_contract` raises `ContractError` when violated)

All "Rules" in §7.2; unknown top-level keys or unknown check names are errors; a check must fit the
column type; `scd2.tracked_columns` ⊆ column names and excludes the primary key and `updated_at`;
`ContractRegistry` requires exactly one `active` contract per entity in `ENTITIES`.

### 7.4 Validation algorithm (`validate_event`)

Input: `NormalisedEvent`, active `Contract`, `reference_time`. Violations accumulate; no early exit.

For `op ∈ {c, u, r}` (row = `after`):
1. `unknown = keys(row) − columns − ignored_columns` → one `UNKNOWN_COLUMN` (SCHEMA) per column.
2. `missing = columns − keys(row)` → one `MISSING_COLUMN` (SCHEMA) per column.
3. For each contract column present in `row`:
   1. value `None`: if it is the primary key → `PK_INVALID`; elif not nullable → `NOT_NULL`; continue.
   2. `coerce_value` fails → `TYPE_MISMATCH` (or `PK_INVALID` for the primary key); continue.
   3. Run each check; failure → rule named after the check (`REGEX`, `ALLOWED_VALUES`, `MIN`, `MAX`,
      `MAX_LENGTH`, `NOT_IN_FUTURE`).
4. If no violations: `record` = typed values of contract columns (ignored columns dropped).

For `op = d` (row = `before`): only the primary key is checked (present, non-null, integer). Schema
checks are skipped (a drift will be caught on the next c/u event; deletes must never be stuck).
`record = {primary_key: value}`.

Results: `ok` → `to_staging_row`; otherwise → `to_quarantine_row` (schema violations included, so the
blocked events are visible).

### 7.5 Complete example — `contracts/customers/v1.yaml`

```yaml
contract_version: 1
entity: customers
status: active
owner: data-platform
description: Customer master data from the shop OLTP database.
source_table: public.customers
primary_key: customer_id

columns:
  - name: customer_id
    type: integer
    nullable: false
    description: Source primary key.
    checks:
      - min: 1
  - name: name
    type: string
    nullable: false
    checks:
      - max_length: 200
  - name: email
    type: string
    nullable: false
    checks:
      - regex: '^[^@\s]+@[^@\s]+\.[^@\s]+$'
      - max_length: 320
  - name: city
    type: string
    nullable: true
    checks:
      - max_length: 100
  - name: tier
    type: string
    nullable: false
    checks:
      - allowed_values: [bronze, silver, gold]
  - name: updated_at
    type: timestamp
    nullable: false
    checks:
      - not_in_future: {tolerance_seconds: 300}

ignored_columns: []

quality:
  max_quarantine_rate: 0.05
  max_delete_ratio: 0.5
  min_events_for_ratio_checks: 20

scd2:
  tracked_columns: [name, email, city, tier]
```

`products/v1.yaml`: `product_id` (integer, min 1), `name` (string, not null, max_length 200),
`category` (string, not null, allowed_values `[electronics, books, home, toys, grocery]`), `price`
(decimal, not null, min 0.01, max 100000), `updated_at`; same quality block;
`scd2.tracked_columns: [name, category, price]`.

`orders/v1.yaml`: `order_id` (integer, min 1), `customer_id` (integer, not null, min 1),
`product_id` (integer, not null, min 1), `quantity` (integer, not null, min 1, max 100), `status`
(string, not null, allowed_values `[placed, paid, shipped, cancelled]`), `updated_at`; quality
`max_quarantine_rate: 0.05`, `max_delete_ratio: 0.5`, `min_events_for_ratio_checks: 20`; no `scd2`.

### 7.6 Compatibility rules (`cdc contracts check`, run in CI)

Between consecutive versions of an entity:

| Change | Severity |
|---|---|
| `primary_key` or `entity` changed | ERROR |
| column removed (incl. moved to `ignored_columns`) | ERROR |
| column type changed | ERROR |
| new column with `nullable: false` | ERROR |
| new nullable column / new ignored column | ok |
| nullable true → false, or a check tightened | WARNING (may raise quarantine rate) |

Plus: every active contract column must exist in `stg_<entity>` with the mapped logical type, and
every `scd2.tracked_columns` entry must exist in the dim table. Any ERROR → exit 2.

### 7.7 Schema drift procedure (demo: `cdc generate --scenario schema_drift`)

1. Generator runs `ALTER TABLE customers ADD COLUMN loyalty_points INTEGER` and updates customers.
2. Next batch: events contain `loyalty_points` → `UNKNOWN_COLUMN` → gate G2 **BLOCKs** the batch.
   Offsets stay uncommitted; every following run blocks on the same events (stop the line).
3. Human decision, recorded in DECISIONS.md:
   - **Acknowledge and ignore**: add `contracts/customers/v2.yaml` = v1 + `ignored_columns:
     [loyalty_points]`, `status: active`; set v1 to `deprecated`; `cdc contracts check`; trigger the DAG.
   - **Model it** (manual migration): add the column to `TableSchema`s, run an `ALTER TABLE … ADD
     COLUMN` on stg and dim tables, then publish a v2 contract declaring it nullable.
4. The next batch re-reads the same offsets, validates against v2 and proceeds.

---

## 8. Quality gates

### 8.1 Gate table

| ID | Gate | Stage | Check | Threshold | Action on failure |
|---|---|---|---|---|---|
| G1 | Envelope | validate | valid JSON, known op, integer lsn/ts_ms, before/after present | per event | QUARANTINE (`ENVELOPE_INVALID`) |
| G2 | Schema: unknown column | validate | event has a column not in `columns` ∪ `ignored_columns` | any event | **BLOCK** |
| G3 | Schema: missing column | validate | contract column absent from `after` | any event | **BLOCK** |
| G4 | Primary key | validate | PK present, non-null, integer | per event | QUARANTINE (`PK_INVALID`) |
| G5 | Type | validate | `coerce_value` succeeds | per event | QUARANTINE (`TYPE_MISMATCH`) |
| G6 | Not-null | validate | non-nullable column has a value | per event | QUARANTINE (`NOT_NULL`) |
| G7 | Value checks | validate | regex / allowed_values / min / max / max_length / not_in_future | per event | QUARANTINE (rule name) |
| G8 | Quarantine rate | validate | per entity: quarantined ÷ (staged + quarantined) | > `quality.max_quarantine_rate` and ≥ `min_events_for_ratio_checks` events | **BLOCK** (overridable) |
| G9 | Mass delete | validate | per entity: staged deletes ÷ staged | > `quality.max_delete_ratio` and ≥ `min_events_for_ratio_checks` events | **BLOCK** (overridable) |
| G10 | Volume spike | audit | `events_total` vs mean of last 10 COMMITTED non-empty batches | > `VOLUME_SPIKE_FACTOR` × mean (needs `VOLUME_MIN_HISTORY` batches) | ALERT |
| G11 | Reconciliation | audit | raw = staged + quarantined + skipped, and table counts = batch counters | exact | **BLOCK** |
| G12 | Staging uniqueness | audit | no Kafka coordinate twice across stg_* + quarantine | 0 | **BLOCK** |
| G13 | Orphan orders | audit | non-delete stg_orders whose customer_id or product_id is in neither the dim nor this batch's staging | 0 | ALERT (late-arriving dimension; self-heals §10.2) |
| G14 | Source lag (freshness) | audit | `now − max_source_ts` | > `SOURCE_LAG_ALERT_MINUTES` | ALERT |
| P0 | Batch marked | publish txn | batch row has status PUBLISHED | 0 violations | **BLOCK** (rollback) |
| P1 | One current version | publish txn | per natural key, exactly one `is_current` row (both dims) | 0 | **BLOCK** (rollback) |
| P2 | Contiguous intervals | publish txn | per key: `valid_from ≤ valid_to`, `valid_to` = next `valid_from`, last = OPEN_END and only last is current | 0 | **BLOCK** (rollback) |
| P3 | Unique keys | publish txn | `customer_sk`, `product_sk`, `order_id` unique | 0 | **BLOCK** (rollback) |
| M1 | Pipeline freshness | monitor | `now − finished_at` of latest COMMITTED/EMPTY batch | > `FRESHNESS_ALERT_MINUTES` | ALERT |
| M2 | Consumer lag | monitor | Σ(high watermark − committed) | > `CONSUMER_LAG_ALERT_EVENTS` | ALERT |
| M3 | Unresolved fact keys | monitor | non-deleted facts with NULL sk older than grace | > 0 after `UNRESOLVED_KEY_GRACE_MINUTES` | ALERT |
| M4 | Connector health | monitor | Connect status of connector and task = RUNNING | not RUNNING / unreachable | ALERT |
| M5 | Replication slot lag | monitor | `pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)` | > `SLOT_LAG_ALERT_BYTES` | ALERT |
| M6 | Quarantine rate 24 h | monitor | Σ quarantined ÷ Σ(staged + quarantined), COMMITTED batches, 24 h | > `QUARANTINE_RATE_ALERT_24H` | ALERT |

Actions:
- **QUARANTINE** — the event goes to `quarantine_events`, the batch continues without it.
- **BLOCK** — the whole batch becomes `BLOCKED`, nothing is published, offsets are not committed,
  `emit_alert(severity="CRITICAL")` is called, the task exits 3 and the Airflow run fails. The next
  run re-reads the same offsets.
- **ALERT** — `emit_alert(severity="WARNING")` (JSON log + optional webhook); the batch continues.

### 8.2 Why these choices
- Row problems are local → quarantine. Schema problems are systemic and need a human decision → block.
- A **high** quarantine rate means "systemic problem disguised as row errors" (e.g. a column changed
  type) → G8 turns it into a block.
- G9 protects against a bad `DELETE` without `WHERE` at the source propagating into history.
- Uniqueness and SCD2 invariants (P1–P3) are checked on the **merged result inside the publish
  transaction**, so a bug can never leave half-published or overlapping history.

### 8.3 Invariant, audit and monitor SQL

Invariant checks are built by `quality/audits.invariant_checks()` (shown for customers; products and
orders are analogous). Audit, monitor and publish templates are constants in `warehouse/sql_templates.py`.

```sql
-- P1_customer
SELECT COUNT(*) AS violations FROM (
  SELECT customer_id FROM {dim_customer_scd2}
  GROUP BY customer_id
  HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1
) AS x;

-- P2_customer
SELECT COUNT(*) AS violations FROM (
  SELECT valid_from, valid_to, is_current,
         LEAD(valid_from) OVER (PARTITION BY customer_id ORDER BY valid_from, source_lsn) AS next_from
  FROM {dim_customer_scd2}
) AS x
WHERE valid_from > valid_to
   OR (next_from IS NULL AND (valid_to <> TIMESTAMP '9999-12-31 00:00:00' OR NOT is_current))
   OR (next_from IS NOT NULL AND (valid_to <> next_from OR is_current));

-- P3_customer  (P3_product on product_sk, P3_orders on fact_orders.order_id)
SELECT COUNT(*) AS violations FROM (
  SELECT customer_sk FROM {dim_customer_scd2} GROUP BY customer_sk HAVING COUNT(*) > 1
) AS x;

-- P0_batch_marked
SELECT COUNT(*) AS violations FROM {batch_metadata}
WHERE batch_id = @batch_id AND status <> 'PUBLISHED';
```
Checks run over whole tables — cheap at this scale; §18 describes scoping them to touched keys.

Audit and monitor SQL (templates in `warehouse/sql_templates.py`):

```sql
-- AUDIT_RECONCILIATION (G11): compared in Python with the batch counters
SELECT
  (SELECT COUNT(*) FROM {raw_cdc_events} WHERE batch_id = @batch_id) AS raw_count,
  (SELECT COUNT(*) FROM {stg_customers} WHERE batch_id = @batch_id)
  + (SELECT COUNT(*) FROM {stg_products} WHERE batch_id = @batch_id)
  + (SELECT COUNT(*) FROM {stg_orders} WHERE batch_id = @batch_id) AS staged_count,
  (SELECT COUNT(*) FROM {quarantine_events} WHERE batch_id = @batch_id) AS quarantined_count;
-- G11 passes iff raw_count = events_total, staged_count = events_staged,
-- quarantined_count = events_quarantined, and events_total = events_skipped + events_staged + events_quarantined.

-- AUDIT_DUPLICATE_OFFSETS (G12)
SELECT COUNT(*) AS violations FROM (
  SELECT kafka_topic, kafka_partition, kafka_offset FROM (
    SELECT kafka_topic, kafka_partition, kafka_offset FROM {stg_customers} WHERE batch_id = @batch_id
    UNION ALL
    SELECT kafka_topic, kafka_partition, kafka_offset FROM {stg_products} WHERE batch_id = @batch_id
    UNION ALL
    SELECT kafka_topic, kafka_partition, kafka_offset FROM {stg_orders} WHERE batch_id = @batch_id
    UNION ALL
    SELECT kafka_topic, kafka_partition, kafka_offset FROM {quarantine_events} WHERE batch_id = @batch_id
  ) AS u
  GROUP BY kafka_topic, kafka_partition, kafka_offset
  HAVING COUNT(*) > 1
) AS d;

-- AUDIT_ORPHAN_ORDERS (G13)
SELECT COUNT(*) AS violations
FROM {stg_orders} AS o
WHERE o.batch_id = @batch_id
  AND o.source_op <> 'd'
  AND (
    (NOT EXISTS (SELECT 1 FROM {dim_customer_scd2} AS c WHERE c.customer_id = o.customer_id)
     AND NOT EXISTS (SELECT 1 FROM {stg_customers} AS sc
                     WHERE sc.batch_id = @batch_id AND sc.customer_id = o.customer_id))
    OR
    (NOT EXISTS (SELECT 1 FROM {dim_product_scd2} AS p WHERE p.product_id = o.product_id)
     AND NOT EXISTS (SELECT 1 FROM {stg_products} AS sp
                     WHERE sp.batch_id = @batch_id AND sp.product_id = o.product_id))
  );

-- MONITOR_UNRESOLVED_KEYS (M3), @cutoff = now - UNRESOLVED_KEY_GRACE_MINUTES
SELECT COUNT(*) AS violations FROM {fact_orders}
WHERE is_deleted = FALSE
  AND (customer_sk IS NULL OR product_sk IS NULL)
  AND order_placed_at < @cutoff;

-- MONITOR_QUARANTINE_24H (M6), @since = now - 24 h
SELECT COALESCE(SUM(events_staged), 0) AS staged,
       COALESCE(SUM(events_quarantined), 0) AS quarantined
FROM {batch_metadata}
WHERE status = 'COMMITTED' AND started_at >= @since;

-- PURGE_STAGING_TEMPLATE ({stg_table} is replaced by the purge code before render), @cutoff = now - retention
DELETE FROM {stg_table}
WHERE staged_at < @cutoff
  AND batch_id IN (SELECT batch_id FROM {batch_metadata}
                   WHERE status IN ('COMMITTED', 'BLOCKED', 'ABANDONED'));
```

`MARK_PUBLISHED`:

```sql
UPDATE {batch_metadata}
SET status = 'PUBLISHED', published_at = @now, updated_at = @now,
    events_applied = @events_applied, events_noop = @events_noop
WHERE batch_id = @batch_id AND status = 'AUDITED';
```

### 8.4 Break-glass overrides
G8 and G9 can be downgraded to ALERT for one run: set Airflow Variable `cdc_allow_gates` to `G9` (or
`G8,G9`), trigger the DAG, then clear the variable. The DAG passes it as `--allow-gates`. The
`GateResult` is stored with `overridden: true`. Schema, reconciliation, uniqueness and invariant
gates cannot be overridden.

---

## 9. SCD Type 2 merge

### 9.1 Algorithm (`compute_scd2_changes`, pure Python, one dimension, one batch)

Inputs: `staged` rows of `stg_<entity>` for the batch; `current` = rows of the dim with
`is_current = TRUE` for the natural keys in `staged`; `batch_id`; `loaded_at` (= publish `now`).

1. Group `staged` by natural key. Sort each group by `(source_lsn, kafka_offset)` — this fixes any
   out-of-order arrival inside the batch (e.g. re-sent events appear after newer ones in the topic).
2. For each key: `cur` = its current row or `None`; `out` = ordered map `sk → row`.
3. For each event `e` in order:
   1. **Stale / duplicate**: if `cur` and `e.source_lsn <= cur.source_lsn` → `stale += 1`; next.
   2. **Upsert ops (`c`, `u`, `r`)**:
      - `h = row_hash(e, tracked_columns)`.
      - If `cur` and not `cur.is_deleted` and `cur.row_hash == h` → `no_change += 1`; next.
        (Touch-only updates such as a changed `updated_at` do not create versions.)
      - `vf = EPOCH_START` if `cur is None and e.source_op == "r"`, else
        `max(e.event_ts, cur.valid_from)` if `cur`, else `e.event_ts`. (The `max` guard keeps
        intervals non-negative even if a clock goes backwards.)
      - If `cur`: close it → copy with `valid_to = vf`, `is_current = FALSE`,
        `closed_batch_id = batch_id`; `out[cur.sk] = closed`.
      - New version: `sk = surrogate_key(entity, key, e.source_lsn)`, tracked columns from `e`,
        `source_updated_at = e.updated_at`, `valid_from = vf`, `valid_to = OPEN_END`,
        `is_current = TRUE`, `is_deleted = FALSE`, `row_hash = h`, `source_lsn`, `source_op`,
        `created_batch_id = batch_id`, `closed_batch_id = NULL`, `loaded_at`.
        `out[sk] = new`; `cur = new`; `applied += 1`.
   3. **Delete (`d`)**:
      - `cur is None` → `unknown_delete += 1`; next (nothing to close; we never saw the key).
      - `cur.is_deleted` → `no_change += 1`; next.
      - `vf = max(e.event_ts, cur.valid_from)`; close `cur` as above; insert a **deletion version**
        copying `cur`'s tracked columns, `source_updated_at` and `row_hash`, with `is_deleted = TRUE`,
        `is_current = TRUE`, `valid_from = vf`, `valid_to = OPEN_END`, `source_lsn = e.source_lsn`,
        `source_op = "d"`; `cur = deletion`; `applied += 1`.
   4. A later `c`/`u` for a deleted key closes the deletion version and opens a new live version
      (re-created row).
4. Emit `ChangeSet(table, key_column=sk_column, rows=out.values() for all keys, mode="upsert")`.
   A version created and closed inside the same batch appears once, in its final state.

`publish` then deletes every `sk` in the ChangeSet from the dim and inserts the rows — a portable
upsert — inside the publish transaction.

### 9.2 Case summary

| Case | Behaviour |
|---|---|
| Several changes to one key in a batch | each becomes its own version, in LSN order; intermediate versions are inserted already closed |
| Delete | close current + deletion version (`is_deleted`), keeps delete time and LSN |
| Delete of unknown key | ignored (`unknown_delete`) |
| Touch-only update | no new version (`no_change`) |
| Out-of-order inside a batch | fixed by sorting on `(source_lsn, kafka_offset)` |
| Older event in a later batch (replay, Debezium re-send) | `source_lsn <= current.source_lsn` → stale, ignored. History is never rewritten in the middle: per-key order is guaranteed by Kafka partitioning, so a lower LSN can only be a duplicate. |
| Quarantined event followed by a valid one | the valid one is applied; the bad state never enters history |
| Re-snapshot | `r` events with a newer LSN: unchanged rows → no_change; changed rows → new version |

### 9.3 Worked example

Before the batch, `dim_customer_scd2` for customer 42 (loaded from the initial snapshot):

| customer_sk | customer_id | city | tier | valid_from | valid_to | is_current | is_deleted | source_lsn | source_op | created_batch_id | closed_batch_id |
|---|---|---|---|---|---|---|---|---|---|---|---|
| sk(42,1000) | 42 | Pune | silver | 1970-01-01 00:00 | 9999-12-31 00:00 | true | false | 1000 | r | b_20261201T000000_a1b2c3 | NULL |

Batch `b_20261209T101500_3fa9c2` reads these events from partition 1 of `cdc.public.customers`
(Debezium restarted after offset 17 and re-sent two events):

| kafka_offset | op | source_lsn | event_ts | city / tier in `after` | note |
|---|---|---|---|---|---|
| 14 | r | 1000 | 2026-11-20 08:00 | Pune / silver | re-delivered snapshot record |
| 15 | u | 2000 | 2026-12-09 10:00 | Mumbai / silver | moved city |
| 16 | u | 2050 | 2026-12-09 10:05 | Mumbai / gold | upgraded |
| 17 | u | 2100 | 2026-12-09 10:07 | Mumbai / gold | only `updated_at` changed |
| 18 | u | 2050 | 2026-12-09 10:05 | Mumbai / gold | duplicate re-sent |
| 19 | u | 2100 | 2026-12-09 10:07 | Mumbai / gold | duplicate re-sent |
| 20 | d | 2200 | 2026-12-09 10:10 | — | deleted |

and from partition 0: customer 77, `op=c`, lsn 2010, 10:01, Delhi / bronze.

Processing order for key 42 after sorting by `(source_lsn, kafka_offset)`: 14, 15, 16, 18, 17, 19, 20.

| Event | Decision |
|---|---|
| 14 (lsn 1000) | 1000 ≤ 1000 → stale |
| 15 (lsn 2000) | hash differs → close sk(42,1000) at 10:00; open sk(42,2000) |
| 16 (lsn 2050) | hash differs → close sk(42,2000) at 10:05; open sk(42,2050) |
| 18 (lsn 2050) | 2050 ≤ 2050 → stale |
| 17 (lsn 2100) | hash equal → no_change (current LSN stays 2050) |
| 19 (lsn 2100) | hash equal → no_change |
| 20 (lsn 2200) | delete → close sk(42,2050) at 10:10; open deletion version sk(42,2200) |

After publish:

| customer_sk | customer_id | city | tier | valid_from | valid_to | is_current | is_deleted | source_lsn | source_op | created_batch_id | closed_batch_id |
|---|---|---|---|---|---|---|---|---|---|---|---|
| sk(42,1000) | 42 | Pune | silver | 1970-01-01 00:00 | 2026-12-09 10:00 | false | false | 1000 | r | b_20261201T000000_a1b2c3 | b_20261209T101500_3fa9c2 |
| sk(42,2000) | 42 | Mumbai | silver | 2026-12-09 10:00 | 2026-12-09 10:05 | false | false | 2000 | u | b_20261209T101500_3fa9c2 | b_20261209T101500_3fa9c2 |
| sk(42,2050) | 42 | Mumbai | gold | 2026-12-09 10:05 | 2026-12-09 10:10 | false | false | 2050 | u | b_20261209T101500_3fa9c2 | b_20261209T101500_3fa9c2 |
| sk(42,2200) | 42 | Mumbai | gold | 2026-12-09 10:10 | 9999-12-31 00:00 | true | true | 2200 | d | b_20261209T101500_3fa9c2 | NULL |
| sk(77,2010) | 77 | Delhi | bronze | 2026-12-09 10:01 | 9999-12-31 00:00 | true | false | 2010 | c | b_20261209T101500_3fa9c2 | NULL |

ChangeSet = 5 rows (1 closed + 4 new). Counters: applied 4, stale 2, no_change 2, unknown_delete 0.
`sk(a,b)` stands for `surrogate_key("customers", a, b)`.

### 9.4 Idempotent replay

Running publish for the **same** batch again is a no-op (status already PUBLISHED). Feeding the **same
events** in a new batch (Kafka commit failed, offsets reset, Debezium re-send) yields: key 42 current
LSN 2200 ≥ every event LSN → all stale; key 77 LSN 2010 → stale. ChangeSet empty, warehouse unchanged.
Surrogate keys are deterministic, so `cdc rebuild-history` reproduces identical rows (§14.4).

---

## 10. Fact table and point-in-time join

### 10.1 Fact changes (`compute_fact_order_changes`, pure)

Per `order_id`, events sorted by `(source_lsn, kafka_offset)`, `cur` = existing fact row or `None`:
1. `cur` and `e.source_lsn <= cur.source_lsn` → stale.
2. `c`/`u`/`r` and `cur is None` → new row: values from the event, `customer_sk = product_sk =
   unit_price = order_amount = NULL`, `order_placed_at = order_updated_at = e.event_ts`,
   `is_deleted = FALSE`.
3. `c`/`u`/`r` and `cur` exists: if `customer_id, product_id, quantity, status` are unchanged and not
   deleted → no_change. Otherwise update those values; `order_updated_at = e.event_ts`;
   `is_deleted = FALSE`; if `customer_id` changed → `customer_sk = NULL`; if `product_id` changed →
   `product_sk = unit_price = NULL`; `order_amount = quantity * unit_price` (NULL if no price).
   `order_placed_at` never changes.
4. `d`: `cur is None` → unknown_delete; already deleted → no_change; else `is_deleted = TRUE`,
   `order_updated_at = e.event_ts`.
5. Every applied change sets `source_lsn`, `source_op`, `batch_id`, `loaded_at`.

### 10.2 Point-in-time key resolution (inside the publish transaction, after the upserts)

"Which version of the customer was valid **when the order was placed**?" — so revenue is attributed to
the tier the customer had at that time, even if they are upgraded or deleted later.

```sql
-- RESOLVE_CUSTOMER_SK
UPDATE {fact_orders} AS f
SET customer_sk = d.customer_sk
FROM {dim_customer_scd2} AS d
WHERE d.customer_id = f.customer_id
  AND d.valid_from <= f.order_placed_at
  AND f.order_placed_at < d.valid_to
  AND (f.customer_sk IS NULL OR f.customer_sk <> d.customer_sk);

-- RESOLVE_PRODUCT_SK
UPDATE {fact_orders} AS f
SET product_sk = p.product_sk,
    unit_price = p.price,
    order_amount = f.quantity * p.price
FROM {dim_product_scd2} AS p
WHERE p.product_id = f.product_id
  AND p.valid_from <= f.order_placed_at
  AND f.order_placed_at < p.valid_to
  AND (f.product_sk IS NULL OR f.product_sk <> p.product_sk
       OR f.order_amount IS NULL OR f.order_amount <> f.quantity * p.price);
```

- **Late-arriving dimension**: an order whose customer is not loaded yet keeps `customer_sk = NULL`
  (mart shows tier `unknown`, G13 alerts). The next publish that loads the customer fills it.
- **Self-healing**: the statements re-point any fact whose key is not the correct PIT version — e.g.
  a customer change with an earlier timestamp that arrived in a later batch (other topic lagged).
- Intervals never overlap (P2), so at most one version matches; BigQuery would even raise an error
  if two did.
- Example: order 9001 (customer 42, product 5, qty 3) placed at 10:06 resolves to sk(42,2050), tier
  gold; product 5 price 20.00 at 10:06 → `unit_price 20.00`, `order_amount 60.00`. When it becomes
  `paid`, the mart row (2026-12-09, gold) includes 60.00, and stays gold after customer 42 is deleted.

### 10.3 Mart (`build_marts`, full rebuild via `replace_table`)

```sql
SELECT
  CAST(f.order_placed_at AS DATE)                         AS order_date,
  COALESCE(c.tier, 'unknown')                             AS customer_tier,
  COUNT(*)                                                AS orders_count,
  SUM(f.quantity)                                         AS units_sold,
  COALESCE(SUM(f.order_amount), 0)                        AS revenue,
  SUM(CASE WHEN f.order_amount IS NULL THEN 1 ELSE 0 END) AS orders_missing_price,
  @built_at                                               AS built_at,
  @batch_id                                               AS batch_id
FROM {fact_orders} AS f
LEFT JOIN {dim_customer_scd2} AS c ON c.customer_sk = f.customer_sk
WHERE f.is_deleted = FALSE
  AND f.status IN ('paid', 'shipped')
GROUP BY 1, 2
```

---

## 11. Offsets and delivery guarantees

### 11.1 Write-audit-publish

- **Write**: raw and staging tables, tagged by `batch_id`. Consumers never read them.
- **Audit**: gates and audits on staged data; invariants on the merged result before commit.
- **Publish**: one transaction makes the batch visible in dims/fact **and** marks it PUBLISHED.

### 11.2 Why there is no loss and no duplication ("effectively once")

| Mechanism | Prevents |
|---|---|
| Offsets planned at start and stored in `batch_metadata.offset_ranges` | reading a moving target; the batch is reproducible |
| Kafka offsets committed only after PUBLISHED | loss: a crash before publish re-reads the same events |
| Publish data + status change in one transaction | half-published batches |
| `source_lsn` per key (stale skip) | duplication: replayed or re-sent events change nothing |
| Deterministic surrogate keys | replays and rebuilds produce identical rows |
| Every write step = delete-by-batch then insert | duplicates from task retries |

### 11.3 Recovery (`recover`, first thing `start_batch` does)

1. Every `PUBLISHED` batch → commit its offsets → `COMMITTED` (roll forward: data is already published).
2. Every in-flight batch (`STARTED`…`AUDITED`) → `ABANDONED` (roll back: nothing was published; its
   events are re-read by the new batch).
3. `BLOCKED` batches stay as they are (terminal); the new batch re-reads their offsets.

Precondition: only one loader at a time (Airflow `max_active_runs=1` + pool `warehouse_pool`).

---

## 12. Pipeline steps

### 12.1 Shared rules
- Every step loads the batch, calls `require_status`, does its work, records its duration, logs
  with `batch_id` and `step` context.
- Every warehouse write in steps before publish uses `replace_batch_rows` (idempotent).
- One `now` per step invocation (from `ctx.now_fn()`); publish uses the same `now` for `loaded_at`
  and `published_at`.

### 12.2 Step table

| Step | CLI | Accepts status | Sets status | Writes | Raises (exit code) |
|---|---|---|---|---|---|
| `start_batch` | `cdc batch start` | — | STARTED or EMPTY | recovery; `batch_metadata` row with `offset_ranges` | KafkaIOError (1), OffsetOutOfRangeError (1) |
| `extract` | `cdc batch extract` | STARTED, EXTRACTED | EXTRACTED | `raw_cdc_events`; `events_total` | EmptyBatchSignal (99), BatchStateError (4), ExtractTimeoutError (1) |
| `validate` | `cdc batch validate` | EXTRACTED, STAGED | STAGED or BLOCKED | `stg_*`, `quarantine_events`; `events_skipped/staged/quarantined`, `max_source_ts`, `contract_versions`, `gate_results` | GateBlockedError (3), ContractError (2) |
| `audit` | `cdc batch audit` | STAGED, AUDITED | AUDITED or BLOCKED | `gate_results`; alerts | GateBlockedError (3) |
| `publish` | `cdc batch publish` | AUDITED (PUBLISHED/COMMITTED → no-op) | PUBLISHED or BLOCKED | dims, fact, `events_applied/noop`, `published_at` | GateBlockedError (3) on invariant failure, WarehouseError (1) |
| `commit_offsets` | `cdc batch commit` | PUBLISHED (COMMITTED → no-op) | COMMITTED | Kafka commit; `committed_at`, `finished_at` | KafkaIOError (1) |
| `build_marts` | `cdc build-marts` | latest COMMITTED | — | `mart_revenue_by_tier_daily` | WarehouseError (1) |

Publish detail: (1) read `stg_customers`, `stg_products`, `stg_orders` for the batch; (2) customers →
`compute_scd2_changes`; products → `compute_scd2_changes`; orders → `compute_fact_order_changes`
(existing rows via `fetch_by_keys`); (3) `wh.publish(change_sets=[customers, products, orders],
statements=[RESOLVE_CUSTOMER_SK, RESOLVE_PRODUCT_SK, MARK_PUBLISHED], checks=invariant_checks(),
params={batch_id, now, events_applied, events_noop})`; (4) on `InvariantViolationError` → set BLOCKED
with `error_message` and the failing P-gates, raise `GateBlockedError`.

---

## 13. Warehouse adapter

### 13.1 Why an adapter
The pipeline speaks to one interface (INTERFACES §4.17): create tables, run templated SQL, append
rows, replace a batch's rows, fetch rows by key, publish atomically, replace a table. DuckDB runs in
tests and locally in milliseconds; BigQuery is production. All business logic (validation, SCD2,
facts) is pure Python and identical for both. Neither backend enforces primary keys (BigQuery can't;
DuckDB 1.1 would reject delete-then-reinsert of the same key in one transaction), so uniqueness is
verified by audits.

### 13.2 DuckDB
Single file `DUCKDB_PATH`, single writer. Explicit `BEGIN`/`COMMIT`/`ROLLBACK`. Timestamps stored
naive UTC. A locked file is retried for 30 s then `WarehouseLockedError`. Do not open the file from
the host while Airflow runs (pause the DAGs, or use `docker compose exec airflow /opt/cdc-venv/bin/cdc query …`).

### 13.3 BigQuery
- **Batch load jobs** (`load_table_from_json`) for every insert — free, no streaming buffer, rows are
  immediately available to DML.
- Publish = load each ChangeSet into `_chg_<table>_<batch_id>` (1-day expiration), then one script:

```sql
BEGIN
  BEGIN TRANSACTION;
  DELETE FROM `p.d.dim_customer_scd2`
    WHERE customer_sk IN (SELECT customer_sk FROM `p.d._chg_dim_customer_scd2_<batch_id>`);
  INSERT INTO `p.d.dim_customer_scd2` (<columns>)
    SELECT <columns> FROM `p.d._chg_dim_customer_scd2_<batch_id>`;
  -- … same for dim_product_scd2 and fact_orders …
  -- RESOLVE_CUSTOMER_SK; RESOLVE_PRODUCT_SK; MARK_PUBLISHED
  IF (SELECT violations FROM (<P1_customer sql>)) > 0 THEN
    RAISE USING MESSAGE = 'INVARIANT_FAILED:P1_customer';
  END IF;
  -- … one IF per check …
  COMMIT TRANSACTION;
EXCEPTION WHEN ERROR THEN
  ROLLBACK TRANSACTION;
  RAISE USING MESSAGE = @@error.message;
END;
```
- Then drop the `_chg_` tables. Partitioning/clustering per INTERFACES §6.1.
- Constraint: 1,500 load jobs per table per day → batch interval ≥ 2 min (we use 5).
- Needs a billing-enabled project (the free sandbox may not allow DML — verify in Phase 11); set a
  budget alert. Credentials only via `GOOGLE_APPLICATION_CREDENTIALS`.

---

## 14. Replay and recovery tools

### 14.1 Automatic recovery
§11.3. Step retries are safe because each step is idempotent.

### 14.2 Re-processing a BLOCKED batch
Fix the cause (new contract version, override variable, code fix), then trigger `cdc_load`. A new
batch is created from the committed offsets; the BLOCKED batch stays as an audit record.

### 14.3 Reconciliation (`cdc reconcile`)
Compares source Postgres with the warehouse per entity: source keys vs current non-deleted dim/fact
keys, and tracked-attribute hashes (dims) or `customer_id, product_id, quantity, status` (fact). Keys
whose newest quarantined event has a higher LSN than the warehouse version are excluded and counted
as `excluded_pending_quarantine`. Proves "no loss, no duplication" after chaos tests.

### 14.4 Full rebuild (`cdc rebuild-history --yes`)
1. Refuse if any batch is in flight (pause DAGs first).
2. For each COMMITTED batch in `batch_id` order: read its `raw_cdc_events`, normalise and validate
   with the active contracts (reference time = the batch's `started_at`), and apply
   `compute_scd2_changes` / `compute_fact_order_changes` to in-memory state using the batch's own
   `batch_id` and `loaded_at = published_at`.
3. `wh.publish` with `ChangeSet(mode="replace")` for both dims and the fact, the two resolve
   statements, and checks P1–P3; then `build_marts`.
With unchanged contracts the result is identical to the incremental tables (an integration test
asserts this). Use it after a logic bug fix or a contract change that should apply to history.

---

## 15. Airflow

All DAGs: Airflow 3 (`from airflow.sdk import DAG`), `BashOperator` from
`airflow.providers.standard.operators.bash`, `start_date=2026-01-01 UTC`, `catchup=False`,
`max_active_runs=1`, `tags=["cdc"]`, every task in pool `warehouse_pool` (1 slot, created by
`docker/airflow/entrypoint.sh`), commands call `/opt/cdc-venv/bin/cdc`. DAG files contain no business
logic and import nothing from `cdc_pipeline`.

### 15.1 DAGs

| DAG | Schedule | Tasks |
|---|---|---|
| `cdc_load` | `*/5 * * * *` | start_batch → extract → validate → audit → publish → commit_offsets → build_marts |
| `cdc_monitor` | `*/15 * * * *` | monitor |
| `cdc_housekeeping` | `@daily` | housekeeping |

### 15.2 `cdc_load` tasks

`BID = "{{ ti.xcom_pull(task_ids='start_batch') }}"`

| task_id | Command | Retries | retry_delay | Timeout | Other |
|---|---|---|---|---|---|
| start_batch | `cdc batch start --triggered-by "{{ run_id }}"` | 2 | 30 s | 5 min | `do_xcom_push=True` (last stdout line = batch_id) |
| extract | `cdc batch extract --batch-id BID` | 3 | 30 s, exponential | 10 min | `skip_on_exit_code=99` |
| validate | `cdc batch validate --batch-id BID --allow-gates "{{ var.value.get('cdc_allow_gates', '') }}"` | 0 | — | 10 min | deterministic → no retry |
| audit | `cdc batch audit --batch-id BID` | 0 | — | 10 min | deterministic → no retry |
| publish | `cdc batch publish --batch-id BID` | 2 | 60 s | 15 min | |
| commit_offsets | `cdc batch commit --batch-id BID` | 5 | 30 s, exponential | 5 min | |
| build_marts | `cdc build-marts --batch-id BID` | 2 | 60 s | 10 min | |

Dependencies are linear. `on_failure_callback` (stdlib only, in the DAG file) logs the failure and
posts to `ALERT_WEBHOOK_URL` if set.

### 15.3 What stops a run

| Situation | Effect |
|---|---|
| No events (`EMPTY`) | extract exits 99 → skipped; downstream skipped; run = success |
| BLOCK gate in validate/audit | exit 3, no retries → run failed; offsets untouched |
| Invariant failure in publish | rolled back, batch BLOCKED, exit 3; retries see BLOCKED → exit 4; run failed |
| Kafka/warehouse outage | task retries with backoff; if exhausted → run failed; next run recovers (§11.3) |
| Commit failure after publish | commit task retries 5×; if exhausted, next run's recovery commits |
| build_marts failure | data already committed; next run rebuilds the mart |

`cdc_monitor` runs `cdc monitor --fail-on-alert` (retries 0): the task turns red when any M-check
fails. `cdc_housekeeping` runs `cdc housekeeping` (retries 1).

---

## 16. Failure modes

| # | Failure | Detection | Behaviour | Recovery |
|---|---|---|---|---|
| 1 | Kafka down during extract | `ExtractTimeoutError`/`KafkaIOError` | extract retries 3×; batch stays STARTED | automatic once Kafka is back; next run abandons the old batch and re-plans |
| 2 | Debezium connector/task FAILED | M4 | no new events; WAL retained | `cdc connector restart`; Debezium resumes from its offset (duplicates → stale) |
| 3 | Connector down for long → WAL growth on source | M5 slot lag | source disk fills if ignored | restart connector; last resort: drop slot, re-register (new snapshot; unchanged rows → no_change) |
| 4 | Warehouse error during publish | exception in `publish` | transaction rolled back; status AUDITED | publish retries; or next run abandons and re-reads |
| 5 | Crash after publish, before Kafka commit | status PUBLISHED | data visible, offsets not committed | commit retries; else `recover` commits next run. Re-read events would be stale anyway |
| 6 | Crash in extract/validate/audit | status unchanged | partial batch rows | step retry overwrites by batch_id; or next run abandons |
| 7 | Invalid rows (bad email, tier, price…) | G1, G4–G7 | quarantined, batch proceeds | fix at source → new change event flows through |
| 8 | Column added at source (schema drift) | G2 | batch BLOCKED, run fails every time | contract v2 (§7.7), trigger DAG |
| 9 | Column type changed at source | G5 en masse → G8 | batch BLOCKED | contract + warehouse migration |
| 10 | Mass delete at source | G9 | batch BLOCKED | confirm with source owner; override `cdc_allow_gates=G9` for one run |
| 11 | Duplicate delivery (Debezium at-least-once) | stale counter | ignored via LSN | none needed |
| 12 | Order arrives before its customer/product | G13, M3 | fact keys NULL, mart `unknown` | self-heals when the dim arrives (§10.2) |
| 13 | Kafka retention removed uncommitted events | `OffsetOutOfRangeError` in start_batch | run fails — data loss | RUNBOOK: re-snapshot (new slot or incremental snapshot), then `cdc reconcile` |
| 14 | DuckDB file locked | `WarehouseLockedError` | task fails after 30 s | retries; avoid opening the file while DAGs run |
| 15 | Bug produces bad history | P1–P3 | publish rolled back, BLOCKED | fix code, trigger DAG; `cdc rebuild-history` if earlier batches were affected |
| 16 | Contract file broken | `ContractError` / CI `cdc contracts check` | validate exits 2 | fix the YAML |
| 17 | Future `updated_at` (clock skew/bug) | `NOT_IN_FUTURE` | quarantined | fix source clock |
| 18 | BigQuery quota / transient error | exception | task retries | lower frequency if quota-bound |
| 19 | Airflow scheduler down | M1 cannot run either (same Airflow) | nothing loads; WAL and Kafka buffer | restart Airflow; catch-up is bounded by `MAX_EVENTS_PER_PARTITION` per run. At scale: external monitor (§18) |

---

## 17. Observability

**Logs.** JSON lines on stderr: `ts, level, logger, msg, batch_id, step, entity` plus counters. Every
step logs start, end, duration and counts. Alerts are log lines with `"alert": true`, `code`,
`severity` (also posted to `ALERT_WEBHOOK_URL` if set). Airflow keeps task logs.

**Metrics** (computed by `cdc metrics` from `batch_metadata` and staging tables; never typed in by hand):

| Metric | Definition |
|---|---|
| End-to-end latency p50/p95/max | per staged non-snapshot event in COMMITTED batches: `committed_at − source_ts` |
| Batch throughput (events/s) p50 | per batch: `events_total ÷ (committed_at − started_at)` |
| Sustained events/s | Σ `events_total` ÷ window length |
| Quarantine rate | Σ `events_quarantined` ÷ Σ(`events_staged` + `events_quarantined`) |
| Step duration p50 | from `step_durations_ms` |
| Batches by status | count per status in window |
| Recovery time | with `--fault-cleared-at T`: `committed_at` of the first COMMITTED batch started after T, minus T |

Latency is dominated by the 5-minute schedule; expect it to be bounded by roughly schedule + run
time, but record only what `cdc metrics` reports in `docs/RESULTS.md`.

**Alerts**: G10, G13, G14, M1–M6, any BLOCK (G2, G3, G8, G9, G11, G12, P0–P3), and Airflow task failure.

---

## 18. Trade-offs, alternatives, and 100× scale

| Decision | Alternative | Why this one (here) |
|---|---|---|
| Micro-batches via Airflow every 5 min | Kafka Connect BigQuery sink / Storage Write API streaming | WAP gates, atomic publish, replay and BigQuery cost/quotas are simpler with bounded batches; latency of minutes is enough for analytics |
| JSON + contracts | Avro/Protobuf + Schema Registry | fewer moving parts; contracts are readable and versioned in git |
| SCD2 logic in Python, warehouse does delete+insert | SQL `MERGE` in the warehouse | unit-testable without a DB, identical on DuckDB and BigQuery, batches are bounded |
| Full-table invariant checks | checks scoped to touched keys | trivial cost at this size |
| Deletion version row | only close the current row | delete time and LSN are explicit; current state = `is_current AND NOT is_deleted` |
| Stale-skip by LSN | re-sequence history on late events | per-key order is guaranteed by Kafka partitioning; rewriting history is complex |
| Commit offsets to Kafka after publish | store offsets only in the warehouse | both: warehouse `offset_ranges` is the truth, Kafka commit is the cursor; recovery reconciles them |
| Block the whole batch | per-entity publish | simpler and safer; costs head-of-line blocking (acceptable, it forces a decision) |
| BashOperator + CLI | TaskFlow `@task` importing the package | dependency isolation; the pipeline is testable and runnable without Airflow |

**At 100× (≈ hundreds of events/s, TB-scale history):**
- Kafka: 3+ brokers, RF=3, `min.insync.replicas=2`, more partitions; Avro + Schema Registry with
  BACKWARD compatibility; bounded retention with lag alerts.
- Debezium: incremental snapshots via a signal table; `REPLICA IDENTITY DEFAULT` to cut WAL; monitor
  slot lag in the database's own alerting.
- Loading: per-entity tasks in parallel (dynamic task mapping), or a long-running consumer service
  instead of Airflow scheduling; Parquet/Avro files to GCS + load jobs, or the Storage Write API in
  pending mode (still atomic per stream commit).
- Merge: move SCD2 into a warehouse `MERGE` over a staging table (set-based), partition-prune on
  touched keys, scope invariants to touched keys, cluster dims on natural key.
- Marts: incremental by affected `order_date`s instead of full rebuild; dbt for transformations and
  tests.
- Ops: Prometheus/Grafana or Cloud Monitoring, OpenLineage, an external watchdog for the scheduler,
  a quarantine review UI with replay; IaC (Terraform) for BigQuery datasets and IAM.
- Alternative stack: Flink CDC or Spark Structured Streaming into Iceberg/Delta tables with MERGE.

---

## 19. Interview questions

1. **How do you guarantee no loss and no duplicates?** Offsets are planned up front and committed only
   after a publish transaction that also marks the batch PUBLISHED. A crash before publish means the
   same events are re-read; a crash after publish is rolled forward by recovery. Replays are harmless
   because each key remembers the LSN of its last applied change and older or equal LSNs are skipped.
   That is "effectively once": at-least-once delivery plus idempotent apply.
2. **What is SCD Type 2, and how do you handle several changes to one key in one batch?** Each change
   becomes a version with `valid_from/valid_to`. Events are sorted by LSN and applied one by one, so
   intermediate versions are inserted already closed; the last one stays current.
3. **How are deletes represented?** Close the current version and insert a deletion version with
   `is_deleted = true`, so history shows when it was deleted and the LSN guards against replays.
4. **What is a replication slot and what can go wrong?** It makes Postgres keep WAL until the consumer
   confirms it. If Debezium stops, WAL accumulates and can fill the disk — hence the slot-lag alert
   and heartbeats.
5. **Why `REPLICA IDENTITY FULL`?** Without it, `before` for updates/deletes holds only the primary
   key. FULL gives the whole old row, at the cost of more WAL.
6. **Contracts vs tests — and how do you evolve a schema?** Contracts are versioned agreements
   enforced at ingestion: row violations are quarantined, schema changes block. A new column needs a
   reviewed v2 contract, checked for backward compatibility in CI.
7. **What is a point-in-time join and how do you handle late-arriving dimensions?** Join the fact to
   the dimension version whose interval contains the order time, so revenue keeps the tier the
   customer had then. Missing versions leave a NULL key that a later publish fills; resolution is
   re-run every publish, so it self-heals.
8. **Why micro-batches instead of streaming into BigQuery?** Bounded batches let us validate, audit and
   publish atomically, replay deterministically, and stay inside load-job quotas at near-zero cost.
   The price is a few minutes of latency.
9. **What happens when Debezium restarts?** It resumes from its last flushed offset and may re-send
   events. They carry the same LSN, so the merge counts them as stale.
10. **What would you change at 100× scale?** Partition and parallelise per entity, Avro + Schema
    Registry, set-based MERGE in the warehouse scoped to touched keys, incremental marts, real
    monitoring stack, and possibly a streaming engine writing to a lakehouse table format.
