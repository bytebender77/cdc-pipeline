# INTERFACES — exact contracts between modules

This file is the single authority for names. Every table, column, function, file, CLI command and
environment variable used anywhere in the project is spelled here. Phases are built separately; they
fit together only if these signatures are followed exactly. A change to anything in this file needs a
DECISIONS.md entry first.

Conventions used below:
- `from __future__ import annotations` in every module; Python 3.11 syntax (`X | None`).
- "Raises" lists only project exceptions (see §3.3) and deliberate `ValueError`s.
- All `datetime` values are timezone-aware UTC unless stated. Adapters convert at the boundary.
- `Row` means `dict[str, Any]` whose keys are exactly the column names of the table in §6.

---

## 1. Repository tree

```
cdc-pipeline/                          (local folder: cdc_pip/)
├── CONTEXT.md                         session primer; read first
├── DECISIONS.md                       decision log (date, decision, why, alternatives)
├── README.md                          what it is, quickstart, status line, links to docs
├── Makefile                           venv, install, lint, format, typecheck, test, test-e2e, up, down, reset, psql, seed,
│                                      generate, register, topics, consume, run-batch, dag-check, airflow-logs, trigger
├── pyproject.toml                     package metadata, `cdc` console script, ruff/mypy/pytest config
├── requirements.txt                   pinned runtime dependencies
├── requirements-dev.txt               `-r requirements.txt` + pinned pytest/ruff/mypy
├── .env.example                       every env var from §5 with defaults or placeholders
├── .gitignore                         .env, data/*, .venv/, *.duckdb, credentials/*.json, __pycache__/
├── docker-compose.yml                 services: postgres, kafka, connect, airflow-db, airflow
├── .github/workflows/ci.yml           ruff, mypy, pytest -m "not e2e and not bigquery"
├── docker/airflow/Dockerfile          FROM apache/airflow:3.0.6-python3.11; builds /opt/cdc-venv
├── docker/airflow/entrypoint.sh       airflow db migrate; create warehouse_pool; exec airflow standalone
├── postgres/init/01_schema.sql        source tables, updated_at trigger, REPLICA IDENTITY FULL
├── postgres/init/02_roles.sh          roles app + debezium, grants, publication cdc_publication
├── debezium/postgres-connector.json   connector config template with ${VAR} placeholders
├── contracts/customers/v1.yaml        data contract, customers
├── contracts/products/v1.yaml         data contract, products
├── contracts/orders/v1.yaml           data contract, orders
├── credentials/.gitkeep               place for a BigQuery service-account key (git-ignored)
├── data/.gitkeep                      DuckDB file and generator manifest (git-ignored)
├── dags/cdc_load.py                   DAG cdc_load (WAP batch every 5 minutes)
├── dags/cdc_monitor.py                DAG cdc_monitor (M1–M6 every 15 minutes)
├── dags/cdc_housekeeping.py           DAG cdc_housekeeping (daily staging purge)
├── docs/DESIGN.md                     architecture and reasoning
├── docs/INTERFACES.md                 this file
├── docs/BUILD_PLAN.md                 phases
├── docs/RUNBOOK.md                    operational procedures (Phase 12)
├── docs/RESULTS.md                    measured results only (Phase 12)
├── src/cdc_pipeline/__init__.py       `__version__ = "0.1.0"`
├── src/cdc_pipeline/cli.py            argparse `cdc` command; maps exceptions to exit codes
├── src/cdc_pipeline/config.py         Settings, load_settings
├── src/cdc_pipeline/errors.py         exception hierarchy, EXIT_CODES
├── src/cdc_pipeline/logging_setup.py  JSON log formatter, configure_logging, log_context
├── src/cdc_pipeline/timeutil.py       utc_now, parse helpers, EPOCH_START, OPEN_END
├── src/cdc_pipeline/types.py          shared types (§3)
├── src/cdc_pipeline/batch_ids.py      new_batch_id, validate_batch_id
├── src/cdc_pipeline/kafka_io.py       EventSource protocol, KafkaEventSource
├── src/cdc_pipeline/envelope.py       entity_for_topic, normalise, compute_event_ts
├── src/cdc_pipeline/connector.py      ConnectClient, render_connector_config
├── src/cdc_pipeline/alerts.py         emit_alert
├── src/cdc_pipeline/contracts/__init__.py   re-exports Contract, ContractRegistry, load_registry, validate_event
├── src/cdc_pipeline/contracts/models.py     ColumnSpec, CheckSpec, QualitySpec, Scd2Spec, Contract
├── src/cdc_pipeline/contracts/loader.py     load_contract, load_registry, ContractRegistry
├── src/cdc_pipeline/contracts/validator.py  coerce_value, validate_event
├── src/cdc_pipeline/contracts/compat.py     CompatIssue, check_compatibility, check_registry
├── src/cdc_pipeline/quality/__init__.py
├── src/cdc_pipeline/quality/gates.py        batch gates G2, G3, G8, G9, G10, G14; overrides
├── src/cdc_pipeline/quality/audits.py       staging audits G11–G13; invariant checks P0–P3
├── src/cdc_pipeline/transform/__init__.py
├── src/cdc_pipeline/transform/hashing.py    canonical_value, row_hash, surrogate_key
├── src/cdc_pipeline/transform/scd2.py       DimSpec, dim_spec_for, compute_scd2_changes
├── src/cdc_pipeline/transform/facts.py      compute_fact_order_changes
├── src/cdc_pipeline/warehouse/__init__.py
├── src/cdc_pipeline/warehouse/schema.py     Column, TableSchema, TABLES, duckdb_ddl
├── src/cdc_pipeline/warehouse/sql_templates.py  SQL templates + render()
├── src/cdc_pipeline/warehouse/base.py       WarehouseAdapter ABC
├── src/cdc_pipeline/warehouse/duckdb_adapter.py   DuckDBWarehouse
├── src/cdc_pipeline/warehouse/bigquery_adapter.py BigQueryWarehouse
├── src/cdc_pipeline/warehouse/factory.py    make_warehouse
├── src/cdc_pipeline/pipeline/__init__.py
├── src/cdc_pipeline/pipeline/state.py       status transitions, require_status
├── src/cdc_pipeline/pipeline/batch_store.py BatchStore
├── src/cdc_pipeline/pipeline/steps.py       PipelineContext, start_batch … commit_offsets, run_batch, recover
├── src/cdc_pipeline/marts.py                build_marts
├── src/cdc_pipeline/monitor.py              M1–M6 checks, run_monitor
├── src/cdc_pipeline/housekeeping.py         purge_staging
├── src/cdc_pipeline/metrics.py              compute_metrics, format_report
├── src/cdc_pipeline/reconcile.py            reconcile_entity (source vs warehouse)
├── src/cdc_pipeline/rebuild.py              rebuild_history
├── src/cdc_pipeline/generator/__init__.py
├── src/cdc_pipeline/generator/seed.py       seed_database
├── src/cdc_pipeline/generator/bad_data.py   BAD_KINDS_BY_ENTITY, make_bad_values
├── src/cdc_pipeline/generator/traffic.py    TrafficConfig, run_traffic, choose_operation, append_manifest
├── tests/conftest.py                  fixtures: settings, clock, duckdb_wh, registry, ctx
├── tests/fakes.py                     FakeEventSource, FakeConnectClient
├── tests/builders.py                  make_envelope, make_raw_event, make_stg_row
├── tests/fixtures/debezium/           customers_read.json, customers_create.json, customers_update.json,
│                                      customers_delete.json, products_update.json, orders_create.json
├── tests/fixtures/contracts/          broken and compat-test contracts (see BUILD_PLAN Phase 4)
├── tests/unit/                        pure tests, no I/O
├── tests/integration/                 DuckDB in-memory + FakeEventSource; no Docker
└── tests/e2e/                         need `make up`; marker `e2e`
```

---

## 2. CLI (`cdc`, defined in `cli.py`)

`def build_parser() -> argparse.ArgumentParser` — the full parser (used by tests to check DAG commands).
`def main(argv: Sequence[str] | None = None) -> int` — entrypoint registered as console script `cdc`.
Logs go to stderr (JSON lines). Stdout carries only the documented output.

| Command | Arguments | Stdout | Notes |
|---|---|---|---|
| `cdc --version` | | version | |
| `cdc config show` | | settings JSON, secrets as `"***"` | |
| `cdc init-warehouse` | | nothing | creates all tables in §6 if missing |
| `cdc contracts check` | `[--dir PATH]` | one line per CompatIssue | exit 2 if any ERROR |
| `cdc connector register` | | connector status JSON | PUT config (idempotent) |
| `cdc connector status` | | status JSON | |
| `cdc connector restart` | | nothing | restarts connector and tasks |
| `cdc seed` | `[--customers 200] [--products 50] [--orders 500] [--seed 42]` | counts JSON | valid data only |
| `cdc generate` | `[--rate 5.0] [--duration 60] [--bad-rate 0.0] [--scenario steady] [--seed N] [--manifest data/generator_manifest.jsonl]` | summary JSON | |
| `cdc batch start` | `[--triggered-by cli]` | the batch_id (last line) | runs `recover` first |
| `cdc batch extract` | `--batch-id ID` | nothing | exit 99 if batch EMPTY |
| `cdc batch validate` | `--batch-id ID [--allow-gates G8,G9]` | nothing | exit 3 on BLOCK |
| `cdc batch audit` | `--batch-id ID` | nothing | exit 3 on BLOCK |
| `cdc batch publish` | `--batch-id ID` | nothing | exit 3 on invariant failure |
| `cdc batch commit` | `--batch-id ID` | nothing | |
| `cdc batch show` | `--batch-id ID` | batch_metadata row JSON | |
| `cdc run-batch` | `[--triggered-by cli] [--allow-gates G8,G9]` | batch_id | all steps in one process; exit 0 for EMPTY |
| `cdc build-marts` | `[--batch-id ID]` | row count | default batch_id: latest COMMITTED |
| `cdc monitor` | `[--fail-on-alert]` | GateResult JSON lines | exit 3 if `--fail-on-alert` and any check failed |
| `cdc housekeeping` | | deleted counts JSON | |
| `cdc metrics` | `[--since-hours 24] [--fault-cleared-at ISO8601] [--format text\|markdown\|json]` | report | |
| `cdc reconcile` | `[--entity customers\|products\|orders]` (default all) | ReconcileResult JSON lines | exit 3 if any mismatch |
| `cdc rebuild-history` | `--yes` | ChangeCounters JSON | refuses without `--yes` |
| `cdc query` | `"SQL"` | JSON lines | read-only; DuckDB opened `read_only=True` |

Exit codes (`errors.EXIT_CODES`): `0` ok · `1` unexpected error · `2` usage/config/contract error ·
`3` gate blocked / monitor alert / reconcile mismatch · `4` batch state error or batch not found ·
`99` empty batch (Airflow `skip_on_exit_code`).

---

## 3. Shared types

### 3.1 `types.py`

```python
Entity = Literal["customers", "products", "orders"]
ENTITIES: tuple[Entity, ...] = ("customers", "products", "orders")
Op = Literal["c", "u", "d", "r"]          # create, update, delete, read (snapshot)
GateAction = Literal["BLOCK", "QUARANTINE", "ALERT"]
ViolationLevel = Literal["SCHEMA", "ROW"]

class BatchStatus(StrEnum):
    STARTED = "STARTED"        # offsets planned, nothing read yet
    EXTRACTED = "EXTRACTED"    # raw_cdc_events written
    STAGED = "STAGED"          # stg_* and quarantine_events written, validate gates passed
    AUDITED = "AUDITED"        # staging audits passed
    PUBLISHED = "PUBLISHED"    # dims/fact committed in warehouse (same transaction as this status)
    COMMITTED = "COMMITTED"    # Kafka offsets committed — terminal success
    EMPTY = "EMPTY"            # no events in planned ranges — terminal
    BLOCKED = "BLOCKED"        # a BLOCK gate or invariant failed — terminal
    ABANDONED = "ABANDONED"    # superseded by recovery before publish — terminal

class Rule(StrEnum):
    ENVELOPE_INVALID = "ENVELOPE_INVALID"
    UNKNOWN_COLUMN = "UNKNOWN_COLUMN"      # SCHEMA
    MISSING_COLUMN = "MISSING_COLUMN"      # SCHEMA
    PK_INVALID = "PK_INVALID"
    TYPE_MISMATCH = "TYPE_MISMATCH"
    NOT_NULL = "NOT_NULL"
    REGEX = "REGEX"
    ALLOWED_VALUES = "ALLOWED_VALUES"
    MIN = "MIN"
    MAX = "MAX"
    MAX_LENGTH = "MAX_LENGTH"
    NOT_IN_FUTURE = "NOT_IN_FUTURE"

@dataclass(frozen=True)
class OffsetRange:
    topic: str
    partition: int
    start_offset: int          # inclusive; first offset to read
    end_offset: int            # exclusive; also the offset to commit after publish
    @property
    def count(self) -> int: ...            # end_offset - start_offset
    def to_dict(self) -> dict[str, Any]: ...  # keys: topic, partition, start_offset, end_offset
    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> OffsetRange: ...

@dataclass(frozen=True)
class RawEvent:
    batch_id: str
    kafka_topic: str
    kafka_partition: int
    kafka_offset: int
    kafka_timestamp: datetime | None
    message_key: str | None       # UTF-8 JSON text
    message_value: str | None     # UTF-8 JSON text; None = tombstone
    extracted_at: datetime
    def to_row(self) -> dict[str, Any]: ...   # raw_cdc_events row
    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> RawEvent: ...

@dataclass(frozen=True)
class NormalisedEvent:
    entity: Entity
    op: Op
    row: Mapping[str, Any]        # Debezium `after` for c/u/r, `before` for d; untyped JSON values
    source_lsn: int               # source.lsn
    source_ts: datetime           # source.ts_ms (commit time)
    is_snapshot: bool             # op == "r"
    kafka_topic: str
    kafka_partition: int
    kafka_offset: int
    message_value: str            # original JSON text (kept for quarantine)

@dataclass(frozen=True)
class Violation:
    rule: Rule
    level: ViolationLevel         # SCHEMA only for UNKNOWN_COLUMN / MISSING_COLUMN
    column: str | None
    message: str
    def to_dict(self) -> dict[str, Any]: ...  # {"rule","level","column","message"}

@dataclass(frozen=True)
class ValidationResult:
    event: NormalisedEvent
    contract_version: int
    record: Mapping[str, Any] | None   # typed values keyed by contract column; None if not ok
    violations: tuple[Violation, ...]
    @property
    def ok(self) -> bool: ...                  # not violations
    @property
    def has_schema_violation(self) -> bool: ...
    @property
    def primary_key_value(self) -> str | None: ...  # str(raw PK value) if present, else None

@dataclass(frozen=True)
class GateResult:
    gate_id: str                  # "G2".."G14", "P0".."P3", "M1".."M6"
    name: str                     # e.g. "quarantine_rate"
    action: GateAction
    passed: bool
    entity: Entity | None
    observed: float | None
    threshold: float | None
    message: str
    overridden: bool = False      # True if a BLOCK was downgraded by --allow-gates
    def to_dict(self) -> dict[str, Any]: ...

@dataclass(frozen=True)
class ChangeSet:
    table: str                    # target table name from §6
    key_column: str               # customer_sk | product_sk | order_id
    rows: tuple[Mapping[str, Any], ...]   # full target rows
    mode: Literal["upsert", "replace"] = "upsert"   # replace = delete ALL rows, then insert

@dataclass(frozen=True)
class ChangeCounters:
    applied: int = 0              # events that changed a target row
    stale: int = 0                # source_lsn <= last applied lsn for the key
    no_change: int = 0            # tracked attributes unchanged
    unknown_delete: int = 0       # delete for a key never seen
    @property
    def noop(self) -> int: ...    # stale + no_change + unknown_delete
    def __add__(self, other: ChangeCounters) -> ChangeCounters: ...
    def to_dict(self) -> dict[str, int]: ...

@dataclass(frozen=True)
class InvariantCheck:
    check_id: str                 # "P0_batch_marked", "P1_customer", ...
    description: str
    sql: str                      # template (§4); returns exactly one row with INT column `violations`

@dataclass(frozen=True)
class PartitionLag:
    topic: str
    partition: int
    committed_offset: int | None
    high_watermark: int
    lag: int                      # high_watermark - (committed_offset or low_watermark)

@dataclass(frozen=True)
class BatchRecord:                # one batch_metadata row, decoded
    batch_id: str
    status: BatchStatus
    triggered_by: str
    started_at: datetime
    updated_at: datetime
    finished_at: datetime | None
    published_at: datetime | None
    committed_at: datetime | None
    offset_ranges: tuple[OffsetRange, ...]
    contract_versions: Mapping[str, int] | None
    events_total: int | None
    events_skipped: int | None
    events_staged: int | None
    events_quarantined: int | None
    events_applied: int | None
    events_noop: int | None
    max_source_ts: datetime | None
    gate_results: tuple[GateResult, ...]
    step_durations_ms: Mapping[str, int]
    error_message: str | None
    def to_row(self) -> dict[str, Any]: ...           # JSON-encodes the 4 JSON columns
    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> BatchRecord: ...
```

### 3.2 BatchId rules (`batch_ids.py`)

- Format: `b_` + UTC start time `%Y%m%dT%H%M%S` + `_` + 6 lowercase hex chars. Example `b_20261209T101500_3fa9c2`.
- `BATCH_ID_PATTERN: re.Pattern[str] = re.compile(r"^b_\d{8}T\d{6}_[0-9a-f]{6}$")`.
- Generated only by `steps.start_batch`. Lexical order = start-time order (ties broken randomly).
- Safe to embed in table names (`_chg_<table>_<batch_id>`); every CLI argument is validated.

```python
def new_batch_id(now: datetime, rng: random.Random | None = None) -> str
def validate_batch_id(value: str) -> str          # returns value; raises ValueError if no match
```

### 3.3 `errors.py`

```python
class CdcError(Exception): ...
class ConfigError(CdcError): ...                  # exit 2
class ContractError(CdcError): ...                # exit 2; bad contract file or registry
class EnvelopeError(CdcError): ...                # malformed Debezium message (caught → quarantine)
class BatchNotFoundError(CdcError): ...           # exit 4
class BatchStateError(CdcError): ...              # exit 4; wrong status for the step
class EmptyBatchSignal(CdcError): ...             # exit 99; not an error, a skip signal
class GateBlockedError(CdcError):                 # exit 3
    def __init__(self, batch_id: str, failures: Sequence[GateResult]) -> None: ...
    batch_id: str
    failures: tuple[GateResult, ...]
class KafkaIOError(CdcError): ...                 # exit 1; wraps confluent_kafka.KafkaException
class ExtractTimeoutError(KafkaIOError): ...      # ranges not fully read within timeout
class OffsetOutOfRangeError(KafkaIOError): ...    # committed offset < low watermark (retention loss)
class WarehouseError(CdcError): ...               # exit 1
class WarehouseLockedError(WarehouseError): ...   # DuckDB file locked after retries
class InvariantViolationError(WarehouseError):    # publish rolled back
    def __init__(self, check_ids: Sequence[str]) -> None: ...
    check_ids: tuple[str, ...]
class ConnectorError(CdcError): ...               # Kafka Connect REST failure

EXIT_CODES: dict[type[BaseException], int]        # most specific class wins; default 1
def exit_code_for(exc: BaseException) -> int
```

---

## 4. Module APIs

### 4.1 `config.py`

```python
@dataclass(frozen=True)
class Settings:
    cdc_env: Literal["local", "prod"]
    warehouse_backend: Literal["duckdb", "bigquery"]
    duckdb_path: Path
    bq_project: str | None
    bq_dataset: str
    bq_location: str
    kafka_bootstrap_servers: str
    kafka_consumer_group: str
    kafka_topic_prefix: str
    max_events_per_partition: int
    extract_timeout_seconds: float
    contracts_dir: Path
    source_db_host: str
    source_db_port: int
    source_db_name: str
    source_db_user: str
    source_db_password: str | None = field(repr=False)
    debezium_db_user: str
    debezium_db_password: str | None = field(repr=False)
    connect_url: str
    connector_name: str
    replication_slot_name: str
    source_lag_alert_minutes: int
    freshness_alert_minutes: int
    consumer_lag_alert_events: int
    unresolved_key_grace_minutes: int
    slot_lag_alert_bytes: int
    quarantine_rate_alert_24h: float
    volume_spike_factor: float
    volume_min_history: int
    staging_retention_days: int
    alert_webhook_url: str | None
    log_level: str

    def topic_for(self, entity: Entity) -> str: ...     # f"{kafka_topic_prefix}.public.{entity}"
    @property
    def topics(self) -> tuple[str, ...]: ...            # topic_for(e) for e in ENTITIES
    def source_dsn(self) -> str: ...                    # raises ConfigError if password missing
    def masked(self) -> dict[str, Any]: ...             # for `cdc config show`

def load_settings(env: Mapping[str, str] | None = None) -> Settings
    # env defaults to os.environ; parses types; raises ConfigError on bad value,
    # or if warehouse_backend == "bigquery" and bq_project is None.
```

### 4.2 `logging_setup.py`

```python
def configure_logging(level: str = "INFO") -> None     # JSON lines to stderr
def get_logger(name: str) -> logging.Logger
@contextmanager
def log_context(**fields: Any) -> Iterator[None]       # adds fields (batch_id, step, entity) to every record
```
Each JSON line has keys: `ts` (ISO UTC), `level`, `logger`, `msg`, plus context fields and `extra` fields.

### 4.3 `timeutil.py`

```python
EPOCH_START: datetime   # 1970-01-01T00:00:00Z — valid_from of first version that came from a snapshot
OPEN_END: datetime      # 9999-12-31T00:00:00Z — valid_to of open versions
def utc_now() -> datetime
def from_epoch_ms(ms: int) -> datetime
def parse_iso_utc(value: str) -> datetime              # requires an offset/Z; raises ValueError if naive
def to_naive_utc(dt: datetime) -> datetime             # for DuckDB writes
def from_naive_utc(dt: datetime) -> datetime           # for DuckDB reads
def isoformat_z(dt: datetime) -> str                   # "2026-12-09T10:00:00.000000Z"
```

### 4.4 `kafka_io.py`

```python
class EventSource(Protocol):
    def plan_offsets(self, topics: Sequence[str], max_events_per_partition: int) -> list[OffsetRange]: ...
        # one OffsetRange per partition of every topic, count may be 0.
        # start = committed offset, or low watermark if none committed.
        # end = min(high watermark, start + max_events_per_partition).
        # Raises OffsetOutOfRangeError if committed < low watermark; KafkaIOError on broker errors.
    def read_range(self, ranges: Sequence[OffsetRange], batch_id: str, timeout_s: float) -> list[RawEvent]: ...
        # reads [start, end) of every range using assign() (never subscribe()); ordered by
        # (topic, partition, offset). Raises ExtractTimeoutError if not complete in timeout_s.
    def commit(self, ranges: Sequence[OffsetRange]) -> None: ...
        # synchronous commit of end_offset per partition for the consumer group; skips (with a
        # warning log) any partition whose committed offset is already >= end_offset.
    def lag(self, topics: Sequence[str]) -> list[PartitionLag]: ...
    def close(self) -> None: ...

class KafkaEventSource:            # implements EventSource with confluent_kafka.Consumer
    def __init__(self, bootstrap_servers: str, group_id: str,
                 now_fn: Callable[[], datetime] = utc_now) -> None
        # consumer config: enable.auto.commit=false, enable.auto.offset.store=false,
        # isolation.level=read_committed, auto.offset.reset=earliest

def make_event_source(settings: Settings) -> KafkaEventSource
```
`tests/fakes.py: FakeEventSource(partitions: dict[tuple[str, int], list[tuple[str | None, str | None]]])`
implements the same protocol in memory (list index = offset) with `committed: dict[tuple[str,int], int]`
and a `fail_on: set[str]` hook (`"read"`, `"commit"`) to simulate failures.

### 4.5 `envelope.py`

```python
def entity_for_topic(topic: str, prefix: str) -> Entity
    # "cdc.public.customers" -> "customers"; raises EnvelopeError for unknown topic
def normalise(raw: RawEvent, topic_prefix: str) -> NormalisedEvent | None
    # None for tombstones (message_value is None).
    # Raises EnvelopeError if: invalid JSON; op not in c/u/d/r; source.lsn or source.ts_ms missing
    # or not int; `after` missing for c/u/r; `before` missing for d.
def compute_event_ts(event: NormalisedEvent, record: Mapping[str, Any]) -> datetime
    # op "r": record["updated_at"] (typed). Otherwise: event.source_ts.
```

### 4.6 `contracts/models.py`

```python
ColumnType = Literal["integer", "string", "decimal", "timestamp", "boolean"]
CheckKind = Literal["regex", "allowed_values", "min", "max", "max_length", "not_in_future"]
ContractStatus = Literal["draft", "active", "deprecated"]

@dataclass(frozen=True)
class CheckSpec:
    kind: CheckKind
    value: Any        # regex: str; allowed_values: tuple; min/max: Decimal (loader converts with
                      # Decimal(str(v)) so YAML floats like 0.01 stay exact); max_length: int;
                      # not_in_future: int (tolerance seconds)

@dataclass(frozen=True)
class ColumnSpec:
    name: str
    type: ColumnType
    nullable: bool
    description: str
    checks: tuple[CheckSpec, ...]

@dataclass(frozen=True)
class QualitySpec:
    max_quarantine_rate: float          # 0..1
    max_delete_ratio: float             # 0..1
    min_events_for_ratio_checks: int    # ratio gates skip (pass) below this many events

@dataclass(frozen=True)
class Scd2Spec:
    tracked_columns: tuple[str, ...]

@dataclass(frozen=True)
class Contract:
    contract_version: int
    entity: Entity
    status: ContractStatus
    owner: str
    description: str
    source_table: str                   # "public.customers"
    primary_key: str
    columns: tuple[ColumnSpec, ...]
    ignored_columns: tuple[str, ...]
    quality: QualitySpec
    scd2: Scd2Spec | None               # required for customers/products, forbidden for orders
    @property
    def column_names(self) -> tuple[str, ...]: ...
    def column(self, name: str) -> ColumnSpec: ...     # KeyError if absent
```

### 4.7 `contracts/loader.py`

```python
def load_contract(path: Path) -> Contract
    # yaml.safe_load + structural validation (DESIGN §7.3 rules). Raises ContractError.
class ContractRegistry:
    def __init__(self, contracts: Iterable[Contract]) -> None   # raises ContractError unless exactly one active per entity
    def active(self, entity: Entity) -> Contract
    def versions(self, entity: Entity) -> list[Contract]        # ascending contract_version
    def active_versions(self) -> dict[str, int]                 # {"customers": 1, ...}
def load_registry(contracts_dir: Path) -> ContractRegistry      # reads <dir>/<entity>/v<N>.yaml
```

### 4.8 `contracts/validator.py`

```python
def coerce_value(value: Any, column_type: ColumnType) -> Any
    # integer: int, not bool → int; string: str → str; decimal: str or int → Decimal with exactly
    # 2 decimal places allowed (Decimal(v) == Decimal(v).quantize(Decimal("0.01"))), returns quantized;
    # timestamp: ISO-8601 str with offset → aware UTC datetime; boolean: bool → bool.
    # Raises ValueError on mismatch. None is never passed in (caller handles nulls).
def validate_event(event: NormalisedEvent, contract: Contract,
                   reference_time: datetime) -> ValidationResult
    # algorithm: DESIGN §7.4; reference_time = the batch's started_at (used by not_in_future)
def to_staging_row(result: ValidationResult, batch_id: str, staged_at: datetime) -> Row
    # requires result.ok; builds a stg_<entity> row (non-PK attributes None for op "d")
def to_quarantine_row(result: ValidationResult, batch_id: str, quarantined_at: datetime) -> Row
def envelope_quarantine_row(raw: RawEvent, entity: Entity | None, error: EnvelopeError,
                            quarantined_at: datetime) -> Row
```

### 4.9 `contracts/compat.py`

```python
@dataclass(frozen=True)
class CompatIssue:
    entity: str
    from_version: int | None
    to_version: int
    severity: Literal["ERROR", "WARNING"]
    message: str
def check_compatibility(old: Contract, new: Contract) -> list[CompatIssue]
def check_registry(registry: ContractRegistry) -> list[CompatIssue]
    # consecutive-version compatibility + every active contract column exists in
    # stg_<entity> with the mapped logical type + scd2.tracked_columns exist in the dim table.
```

### 4.10 `quality/gates.py`

```python
OVERRIDABLE_GATES: frozenset[str] = frozenset({"G8", "G9"})
def gate_unknown_columns(results: Sequence[ValidationResult]) -> GateResult        # G2
def gate_missing_columns(results: Sequence[ValidationResult]) -> GateResult        # G3
def gate_quarantine_rate(entity: Entity, staged: int, quarantined: int, quality: QualitySpec) -> GateResult  # G8
def gate_delete_ratio(entity: Entity, deletes: int, staged: int, quality: QualitySpec) -> GateResult         # G9
def gate_volume_spike(events_total: int, history: Sequence[int], factor: float, min_history: int) -> GateResult  # G10
def gate_source_lag(max_source_ts: datetime | None, now: datetime, max_minutes: int) -> GateResult           # G14
def apply_overrides(results: Sequence[GateResult], allowed: frozenset[str]) -> list[GateResult]
    # failed BLOCK results whose gate_id is in allowed ∩ OVERRIDABLE_GATES become
    # action="ALERT", overridden=True. Raises ValueError for ids outside OVERRIDABLE_GATES.
def blocking_failures(results: Sequence[GateResult]) -> list[GateResult]   # action BLOCK and not passed
def alert_failures(results: Sequence[GateResult]) -> list[GateResult]      # action ALERT and not passed
```

### 4.11 `quality/audits.py`

```python
def audit_reconciliation(wh: WarehouseAdapter, batch: BatchRecord) -> GateResult      # G11
def audit_staging_uniqueness(wh: WarehouseAdapter, batch_id: str) -> GateResult       # G12
def audit_orphan_orders(wh: WarehouseAdapter, batch_id: str) -> GateResult            # G13
def invariant_checks() -> list[InvariantCheck]   # P0_batch_marked, P1_customer, P1_product,
                                                 # P2_customer, P2_product, P3_customer,
                                                 # P3_product, P3_orders (DESIGN §8.3)
```

### 4.12 `transform/hashing.py`

```python
def canonical_value(value: Any) -> Any
    # None→None; bool→bool; int→int; Decimal→f"{value:.2f}"; datetime→isoformat_z(value); str→str
def row_hash(record: Mapping[str, Any], columns: Sequence[str]) -> str
    # sha256 hex of json.dumps([canonical_value(record[c]) for c in columns], separators=(",", ":"))
def surrogate_key(entity: Entity, natural_key: int, source_lsn: int) -> int
    # int.from_bytes(sha256(f"{entity}|{natural_key}|{source_lsn}".encode()).digest()[:8], "big") >> 1
```

### 4.13 `transform/scd2.py`

```python
@dataclass(frozen=True)
class DimSpec:
    entity: Entity                    # "customers" | "products"
    table: str                        # "dim_customer_scd2" | "dim_product_scd2"
    sk_column: str                    # "customer_sk" | "product_sk"
    natural_key: str                  # "customer_id" | "product_id"
    tracked_columns: tuple[str, ...]  # from contract.scd2.tracked_columns
def dim_spec_for(contract: Contract) -> DimSpec       # raises ContractError for orders / no scd2
def compute_scd2_changes(spec: DimSpec, staged: Sequence[Mapping[str, Any]],
                         current: Sequence[Mapping[str, Any]], batch_id: str,
                         loaded_at: datetime) -> tuple[ChangeSet, ChangeCounters]
    # staged: stg_<entity> rows of one batch; current: is_current rows of the dim for the keys in
    # staged. Pure. Algorithm: DESIGN §9. Returned ChangeSet.mode == "upsert", key_column = sk_column.
def apply_changes_in_memory(state: dict[int, list[dict[str, Any]]], changes: ChangeSet,
                            natural_key: str) -> None
    # used by rebuild: replaces rows with equal sk inside state[natural_key_value]
```

### 4.14 `transform/facts.py`

```python
def compute_fact_order_changes(staged: Sequence[Mapping[str, Any]],
                               existing: Sequence[Mapping[str, Any]], batch_id: str,
                               loaded_at: datetime) -> tuple[ChangeSet, ChangeCounters]
    # staged: stg_orders rows; existing: fact_orders rows for those order_ids. Pure.
    # Algorithm: DESIGN §10.1. ChangeSet(table="fact_orders", key_column="order_id").
```

### 4.15 `warehouse/schema.py`

```python
LogicalType = Literal["int", "string", "decimal", "timestamp", "bool", "date"]
@dataclass(frozen=True)
class Column:
    name: str
    type: LogicalType
    nullable: bool = True
@dataclass(frozen=True)
class TableSchema:
    name: str
    columns: tuple[Column, ...]
    logical_key: tuple[str, ...]        # documented uniqueness, checked by audits, NOT enforced
    partition_by: str | None = None     # BigQuery DAY partition column
    cluster_by: tuple[str, ...] = ()    # BigQuery clustering
    @property
    def column_names(self) -> tuple[str, ...]: ...
TABLES: dict[str, TableSchema]          # every table in §6, insertion order = creation order
STAGING_TABLES: dict[Entity, str]       # {"customers": "stg_customers", ...}
CONTRACT_TO_LOGICAL: dict[str, LogicalType]  # integer→int, string→string, decimal→decimal,
                                             # timestamp→timestamp, boolean→bool
def duckdb_ddl(table: TableSchema) -> str    # CREATE TABLE IF NOT EXISTS ... (§6.1)
```

### 4.16 `warehouse/sql_templates.py`

Templates reference tables as `{table_name}` and parameters as `@name`. No other braces allowed.

```python
def render(template: str, qualify: Callable[[str], str]) -> str
    # template.format_map({name: qualify(name) for name in TABLES})
def param_names(sql: str) -> set[str]        # names of @params present
def select_batch_rows(table: str) -> str     # SELECT * FROM {table} WHERE batch_id = @batch_id
                                             #   ORDER BY kafka_topic, kafka_partition, kafka_offset
RESOLVE_CUSTOMER_SK: str      # DESIGN §10.2
RESOLVE_PRODUCT_SK: str       # DESIGN §10.2
MARK_PUBLISHED: str           # params: batch_id, now, events_applied, events_noop
MART_REVENUE_SELECT: str      # DESIGN §10.3; params: built_at, batch_id
AUDIT_RECONCILIATION: str     # params: batch_id → raw_count, staged_count, quarantined_count
AUDIT_DUPLICATE_OFFSETS: str  # params: batch_id → violations
AUDIT_ORPHAN_ORDERS: str      # params: batch_id → violations
MONITOR_UNRESOLVED_KEYS: str  # params: cutoff → violations
MONITOR_QUARANTINE_24H: str   # params: since → staged, quarantined
PURGE_STAGING_TEMPLATE: str   # contains {stg_table} replaced by purge code before render; params: cutoff
```

### 4.17 `warehouse/base.py` — the warehouse adapter interface

```python
class WarehouseAdapter(ABC):
    backend: ClassVar[Literal["duckdb", "bigquery"]]

    @abstractmethod
    def create_tables(self) -> None: ...
        # idempotent; creates every table in TABLES that does not exist
    @abstractmethod
    def qualify(self, table: str) -> str: ...
        # DuckDB: "raw_cdc_events"; BigQuery: "`project.dataset.raw_cdc_events`"
    def render(self, template: str) -> str: ...   # concrete: sql_templates.render(template, self.qualify)
    @abstractmethod
    def execute(self, template: str, params: Mapping[str, Any] | None = None) -> int: ...
        # renders, runs one statement, returns affected row count (or 0 if unknown)
    @abstractmethod
    def query(self, template: str, params: Mapping[str, Any] | None = None) -> list[dict[str, Any]]: ...
        # renders, returns rows as dicts with Python types: int, str, Decimal, bool,
        # aware-UTC datetime, date, None
    @abstractmethod
    def insert_rows(self, table: str, rows: Sequence[Mapping[str, Any]]) -> int: ...
        # appends; every row must have exactly TABLES[table].column_names; returns count.
        # DuckDB: executemany INSERT. BigQuery: load job (NEWLINE_DELIMITED_JSON, WRITE_APPEND).
    @abstractmethod
    def delete_batch_rows(self, table: str, batch_id: str) -> int: ...
    def replace_batch_rows(self, table: str, batch_id: str, rows: Sequence[Mapping[str, Any]]) -> int: ...
        # concrete: delete_batch_rows then insert_rows (makes step retries idempotent)
    @abstractmethod
    def fetch_by_keys(self, table: str, key_column: str, keys: Sequence[int],
                      current_only: bool = False) -> list[dict[str, Any]]: ...
        # rows WHERE key_column IN keys [AND is_current]; empty keys → []
    @abstractmethod
    def publish(self, change_sets: Sequence[ChangeSet], statements: Sequence[str],
                checks: Sequence[InvariantCheck], params: Mapping[str, Any]) -> None: ...
        # ONE atomic transaction, in this order:
        #   1. for each ChangeSet: upsert → DELETE target WHERE key_column IN (keys of rows);
        #      replace → DELETE all rows; then INSERT rows
        #   2. run each statement template (in order) with params
        #   3. run each check; any violations > 0 → rollback, raise InvariantViolationError(ids)
        #   4. commit
        # Any other failure → rollback and raise WarehouseError (original exception chained).
    @abstractmethod
    def replace_table(self, table: str, select_template: str, params: Mapping[str, Any]) -> int: ...
        # atomic: DELETE FROM table WHERE TRUE; INSERT INTO table (cols) <select>; returns rows inserted
    @abstractmethod
    def close(self) -> None: ...
    def __enter__(self) -> Self: ...
    def __exit__(self, *exc: object) -> None: ...   # calls close()
```
Parameters must never be `None` (use a different template). Allowed param types: int, str, bool,
Decimal, datetime, date.

### 4.18 `warehouse/duckdb_adapter.py`

```python
class DuckDBWarehouse(WarehouseAdapter):
    backend = "duckdb"
    def __init__(self, path: Path | str, read_only: bool = False, lock_timeout_s: float = 30.0) -> None
        # path ":memory:" for tests. Retries connect every 1 s while the file is locked;
        # raises WarehouseLockedError after lock_timeout_s.
```
Rules: rewrite `@name` → `$name`; pass each statement only the params it references
(`param_names`); convert aware datetimes to naive UTC on write and back on read; `publish` uses a
temp table per ChangeSet (`CREATE TEMP TABLE _chg AS SELECT * FROM <target> LIMIT 0`).

### 4.19 `warehouse/bigquery_adapter.py`

```python
class BigQueryWarehouse(WarehouseAdapter):
    backend = "bigquery"
    def __init__(self, project: str, dataset: str, location: str,
                 client: "bigquery.Client | None" = None) -> None
def to_bq_schema(table: TableSchema) -> list["bigquery.SchemaField"]
def to_query_parameter(name: str, value: Any) -> "bigquery.ScalarQueryParameter"
def build_publish_script(change_tables: Sequence[tuple[ChangeSet, str]], statements: Sequence[str],
                         checks: Sequence[InvariantCheck], qualify: Callable[[str], str]) -> str
    # pure; returns the multi-statement transaction script (DESIGN §13.3)
```

### 4.20 `warehouse/factory.py`

```python
def make_warehouse(settings: Settings, read_only: bool = False) -> WarehouseAdapter
```

### 4.21 `pipeline/state.py`

```python
TERMINAL_STATUSES: frozenset[BatchStatus]    # COMMITTED, EMPTY, BLOCKED, ABANDONED
IN_FLIGHT_STATUSES: frozenset[BatchStatus]   # STARTED, EXTRACTED, STAGED, AUDITED
ALLOWED_TRANSITIONS: dict[BatchStatus, frozenset[BatchStatus]]
    # STARTED→{EXTRACTED, BLOCKED, ABANDONED}; EXTRACTED→{STAGED, BLOCKED, ABANDONED};
    # STAGED→{AUDITED, BLOCKED, ABANDONED}; AUDITED→{PUBLISHED, BLOCKED, ABANDONED};
    # PUBLISHED→{COMMITTED}; terminal→{} . Same-status "transition" is always allowed (re-run).
def assert_transition(current: BatchStatus, new: BatchStatus) -> None      # raises BatchStateError
def require_status(batch: BatchRecord, allowed: Iterable[BatchStatus]) -> None
    # raises EmptyBatchSignal if batch.status is EMPTY and EMPTY not in allowed;
    # BatchStateError otherwise
```

### 4.22 `pipeline/batch_store.py`

```python
class BatchStore:
    def __init__(self, wh: WarehouseAdapter) -> None
    def create(self, record: BatchRecord) -> None
    def get(self, batch_id: str) -> BatchRecord                  # raises BatchNotFoundError
    def update(self, batch_id: str, *, now: datetime, status: BatchStatus | None = None,
               **fields: Any) -> BatchRecord
        # validates transition; sets updated_at=now; sets finished_at=now when entering a terminal
        # status; `fields` names are batch_metadata columns (JSON columns accept Python objects).
    def add_step_duration(self, batch_id: str, step: str, duration_ms: int, now: datetime) -> None
    def list_by_status(self, statuses: Iterable[BatchStatus]) -> list[BatchRecord]   # by started_at
    def recent(self, limit: int, statuses: Iterable[BatchStatus] | None = None) -> list[BatchRecord]
    def latest_success(self) -> BatchRecord | None               # latest COMMITTED or EMPTY by finished_at
```

### 4.23 `pipeline/steps.py`

```python
@dataclass
class PipelineContext:
    settings: Settings
    warehouse: WarehouseAdapter
    registry: ContractRegistry
    source: EventSource | None = None      # required by start_batch, extract, commit_offsets
    now_fn: Callable[[], datetime] = utc_now
    @property
    def store(self) -> BatchStore: ...

@dataclass(frozen=True)
class RecoveryReport:
    committed: tuple[str, ...]             # PUBLISHED batches whose offsets were committed
    abandoned: tuple[str, ...]             # in-flight batches marked ABANDONED

def recover(ctx: PipelineContext) -> RecoveryReport
def start_batch(ctx: PipelineContext, triggered_by: str) -> BatchRecord
def extract(ctx: PipelineContext, batch_id: str) -> BatchRecord
def validate(ctx: PipelineContext, batch_id: str, allowed_gates: frozenset[str] = frozenset()) -> BatchRecord
def audit(ctx: PipelineContext, batch_id: str) -> BatchRecord
def publish(ctx: PipelineContext, batch_id: str) -> BatchRecord
def commit_offsets(ctx: PipelineContext, batch_id: str) -> BatchRecord
def run_batch(ctx: PipelineContext, triggered_by: str = "cli",
              allowed_gates: frozenset[str] = frozenset()) -> BatchRecord
    # start → extract → validate → audit → publish → commit_offsets → marts.build_marts;
    # returns the EMPTY record without raising when there is nothing to do.
```
Each step: accepted input statuses, output status, raises — see DESIGN §12.2 table. Every step wraps
its body in `log_context(batch_id=..., step=...)` and records its duration with `add_step_duration`.

### 4.24 Other modules

```python
# marts.py
def build_marts(wh: WarehouseAdapter, now: datetime, batch_id: str) -> int

# alerts.py
def emit_alert(code: str, message: str, *, severity: Literal["WARNING", "CRITICAL"],
               context: Mapping[str, Any] | None = None, webhook_url: str | None = None) -> None
    # logs JSON with "alert": true; if webhook_url, POST {"text": "..."} (urllib, 5 s timeout);
    # never raises.

# connector.py
class ConnectClient:
    def __init__(self, base_url: str, timeout_s: float = 10.0) -> None
    def put_connector_config(self, name: str, config: Mapping[str, str]) -> dict[str, Any]
    def connector_status(self, name: str) -> dict[str, Any]
    def restart_connector(self, name: str, include_tasks: bool = True) -> None
    # all raise ConnectorError on HTTP error or connection failure
def render_connector_config(template_path: Path, env: Mapping[str, str]) -> dict[str, str]
    # string.Template.substitute over the file text, then json.loads; ConfigError on missing var

# monitor.py
def check_pipeline_freshness(store: BatchStore, now: datetime, max_minutes: int) -> GateResult   # M1
def check_consumer_lag(lags: Sequence[PartitionLag], max_events: int) -> GateResult             # M2
def check_unresolved_fact_keys(wh: WarehouseAdapter, now: datetime, grace_minutes: int) -> GateResult  # M3
def check_connector_health(status: Mapping[str, Any] | None, error: str | None = None) -> GateResult  # M4
def check_slot_lag(lag_bytes: int | None, max_bytes: int) -> GateResult                         # M5
def check_quarantine_rate_24h(wh: WarehouseAdapter, now: datetime, max_rate: float) -> GateResult  # M6
def query_slot_lag_bytes(conn: "psycopg.Connection[Any]", slot_name: str) -> int | None
def run_monitor(settings: Settings, wh: WarehouseAdapter, source: EventSource,
                connect: ConnectClient, slot_lag_fn: Callable[[], int | None],
                now: datetime) -> list[GateResult]
    # a check that itself errors returns passed=False with the error in message

# housekeeping.py
def purge_staging(wh: WarehouseAdapter, now: datetime, retention_days: int) -> dict[str, int]

# metrics.py
@dataclass(frozen=True)
class LatencyStats:
    count: int
    p50_s: float | None
    p95_s: float | None
    max_s: float | None
@dataclass(frozen=True)
class MetricsReport:
    window_start: datetime
    window_end: datetime
    batches_by_status: dict[str, int]
    events_total: int
    events_staged: int
    events_quarantined: int
    quarantine_rate: float | None
    e2e_latency: LatencyStats
    batch_throughput_eps_p50: float | None
    sustained_eps: float | None
    step_duration_ms_p50: dict[str, float]
    recovery_time_s: float | None          # only when fault_cleared_at given
def compute_metrics(wh: WarehouseAdapter, since: datetime, now: datetime,
                    fault_cleared_at: datetime | None = None) -> MetricsReport
def format_report(report: MetricsReport, fmt: Literal["text", "markdown", "json"]) -> str

# reconcile.py
@dataclass(frozen=True)
class ReconcileResult:
    entity: Entity
    source_rows: int
    warehouse_rows: int
    missing_in_warehouse: tuple[int, ...]   # first 20 keys
    extra_in_warehouse: tuple[int, ...]
    mismatched: tuple[int, ...]
    excluded_pending_quarantine: int
    @property
    def ok(self) -> bool: ...
def compare_rows(entity: Entity, source_rows: Mapping[int, Mapping[str, Any]],
                 warehouse_rows: Mapping[int, Mapping[str, Any]], pending_keys: set[int],
                 columns: Sequence[str]) -> ReconcileResult
    # pure: rows keyed by natural key; compares row_hash(row, columns); keys in pending_keys are
    # skipped and counted in excluded_pending_quarantine
def reconcile_entity(source_conn: "psycopg.Connection[Any]", wh: WarehouseAdapter,
                     registry: ContractRegistry, entity: Entity) -> ReconcileResult
    # loads source rows (coerced with the active contract) and current non-deleted dim/fact rows,
    # computes pending_keys from quarantine_events, then calls compare_rows. Columns: the contract's
    # scd2.tracked_columns for dims; customer_id, product_id, quantity, status for orders.

# rebuild.py
def rebuild_history(ctx: PipelineContext) -> ChangeCounters
    # DESIGN §14.4; writes dims + fact with ChangeSet(mode="replace") in one publish()

# generator/seed.py
def seed_database(conn: "psycopg.Connection[Any]", customers: int, products: int, orders: int,
                  rng: random.Random) -> dict[str, int]

# generator/bad_data.py
BadKind = Literal["invalid_email", "bad_tier", "null_name", "negative_price", "bad_category",
                  "zero_quantity", "bad_status", "future_updated_at"]
BAD_KINDS_BY_ENTITY: dict[Entity, tuple[BadKind, ...]]
    # customers: invalid_email, bad_tier, null_name, future_updated_at
    # products:  negative_price, bad_category, null_name
    # orders:    zero_quantity, bad_status
def make_bad_values(entity: Entity, kind: BadKind, rng: random.Random, now: datetime) -> dict[str, Any]

# generator/traffic.py
Scenario = Literal["steady", "burst", "mass_delete", "schema_drift", "orphans"]
OperationKind = Literal["insert_customer", "update_customer", "delete_customer", "insert_product",
                        "update_product", "insert_order", "update_order_status", "delete_order"]
OPERATION_WEIGHTS: dict[OperationKind, int]
    # insert_order 40, update_order_status 25, insert_customer 10, update_customer 10,
    # update_product 5, insert_product 5, delete_order 3, delete_customer 2
@dataclass(frozen=True)
class TrafficConfig:
    rate_per_second: float = 5.0
    duration_seconds: int = 60
    bad_data_rate: float = 0.0
    scenario: Scenario = "steady"
    seed: int | None = None
    manifest_path: Path = Path("data/generator_manifest.jsonl")
@dataclass
class TrafficSummary:
    ops: dict[str, int]
    bad: dict[str, int]
    started_at: datetime
    finished_at: datetime
def choose_operation(rng: random.Random) -> OperationKind
def run_traffic(conn: "psycopg.Connection[Any]", config: TrafficConfig,
                now_fn: Callable[[], datetime] = utc_now,
                sleep_fn: Callable[[float], None] = time.sleep) -> TrafficSummary
def append_manifest(path: Path, entry: Mapping[str, Any]) -> None
    # one JSON line: {"ts","entity","pk","op","kind"}; kind is a BadKind or "orphan_order"
```

---

## 5. Environment variables

All read by `config.load_settings` unless marked *compose*. `.env.example` lists every one.

| Variable | Default | Meaning |
|---|---|---|
| `CDC_ENV` | `local` | `local` or `prod` |
| `WAREHOUSE_BACKEND` | `duckdb` | `duckdb` or `bigquery` |
| `DUCKDB_PATH` | `data/warehouse.duckdb` | DuckDB file |
| `BQ_PROJECT` | *(none)* | required when backend is bigquery |
| `BQ_DATASET` | `cdc` | BigQuery dataset |
| `BQ_LOCATION` | `US` | BigQuery location |
| `GOOGLE_APPLICATION_CREDENTIALS` | *(none)* | path to service-account JSON; read by google-auth, not by Settings |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9094` | host listener (containers use `kafka:9092`) |
| `KAFKA_CONSUMER_GROUP` | `cdc-warehouse-loader` | group whose offsets are committed |
| `KAFKA_TOPIC_PREFIX` | `cdc` | Debezium `topic.prefix` |
| `MAX_EVENTS_PER_PARTITION` | `5000` | batch bound per partition |
| `EXTRACT_TIMEOUT_SECONDS` | `60` | extract read timeout |
| `CONTRACTS_DIR` | `contracts` | contracts root |
| `SOURCE_DB_HOST` | `localhost` | source Postgres (containers use `postgres`) |
| `SOURCE_DB_PORT` | `5433` | host port (containers use `5432`) |
| `SOURCE_DB_NAME` | `shop` | |
| `SOURCE_DB_USER` | `app` | role used by seed/generate/monitor/reconcile |
| `SOURCE_DB_PASSWORD` | *(none)* | secret |
| `DEBEZIUM_DB_USER` | `debezium` | replication role |
| `DEBEZIUM_DB_PASSWORD` | *(none)* | secret; used by postgres init and connector register |
| `POSTGRES_PASSWORD` | *(none)* | *compose*: source superuser password |
| `AIRFLOW_DB_PASSWORD` | *(none)* | *compose*: Airflow metadata DB password |
| `CONNECT_URL` | `http://localhost:8083` | Kafka Connect REST (containers use `http://connect:8083`) |
| `CONNECTOR_NAME` | `cdc-postgres` | |
| `REPLICATION_SLOT_NAME` | `cdc_slot` | must match connector `slot.name` |
| `SOURCE_LAG_ALERT_MINUTES` | `15` | G14 |
| `FRESHNESS_ALERT_MINUTES` | `20` | M1 |
| `CONSUMER_LAG_ALERT_EVENTS` | `10000` | M2 |
| `UNRESOLVED_KEY_GRACE_MINUTES` | `60` | M3 |
| `SLOT_LAG_ALERT_BYTES` | `1073741824` | M5 (1 GiB) |
| `QUARANTINE_RATE_ALERT_24H` | `0.02` | M6 |
| `VOLUME_SPIKE_FACTOR` | `10` | G10 |
| `VOLUME_MIN_HISTORY` | `5` | G10 needs this many past batches |
| `STAGING_RETENTION_DAYS` | `7` | housekeeping |
| `ALERT_WEBHOOK_URL` | *(empty)* | optional Slack-compatible webhook |
| `LOG_LEVEL` | `INFO` | |

Airflow-side names (not env vars): Variable `cdc_allow_gates` (default empty; passed to
`cdc batch validate --allow-gates`), pool `warehouse_pool` (1 slot), DAG ids `cdc_load`,
`cdc_monitor`, `cdc_housekeeping`.

Inside the Airflow container `docker-compose.yml` overrides: `KAFKA_BOOTSTRAP_SERVERS=kafka:9092`,
`SOURCE_DB_HOST=postgres`, `SOURCE_DB_PORT=5432`, `CONNECT_URL=http://connect:8083`,
`DUCKDB_PATH=/data/warehouse.duckdb`, `CONTRACTS_DIR=/opt/cdc/contracts`.

---

## 6. Warehouse tables

No table declares PRIMARY KEY or UNIQUE constraints (BigQuery cannot enforce them, and DuckDB 1.1
rejects delete-then-reinsert of the same key in one transaction). Uniqueness is the `logical_key`,
checked by audits G12 and invariants P1–P3.

Logical → physical types:

| Logical | DuckDB | BigQuery |
|---|---|---|
| int | BIGINT | INT64 |
| string | VARCHAR | STRING |
| decimal | DECIMAL(18,2) | NUMERIC |
| timestamp | TIMESTAMP (naive, always UTC) | TIMESTAMP |
| bool | BOOLEAN | BOOL |
| date | DATE | DATE |

### 6.1 DuckDB DDL (output of `duckdb_ddl` for each table, in creation order)

```sql
CREATE TABLE IF NOT EXISTS raw_cdc_events (
    batch_id        VARCHAR   NOT NULL,
    kafka_topic     VARCHAR   NOT NULL,
    kafka_partition BIGINT    NOT NULL,
    kafka_offset    BIGINT    NOT NULL,
    kafka_timestamp TIMESTAMP,
    message_key     VARCHAR,
    message_value   VARCHAR,
    extracted_at    TIMESTAMP NOT NULL
);  -- logical key (batch_id, kafka_topic, kafka_partition, kafka_offset)

CREATE TABLE IF NOT EXISTS quarantine_events (
    batch_id          VARCHAR   NOT NULL,
    kafka_topic       VARCHAR   NOT NULL,
    kafka_partition   BIGINT    NOT NULL,
    kafka_offset      BIGINT    NOT NULL,
    entity            VARCHAR,              -- NULL only if the topic is unknown
    source_op         VARCHAR,
    primary_key_value VARCHAR,
    source_lsn        BIGINT,
    contract_version  BIGINT,
    violation_rules   VARCHAR   NOT NULL,   -- sorted distinct rule names joined by ","
    violations        VARCHAR   NOT NULL,   -- JSON array of Violation.to_dict()
    message_value     VARCHAR,
    quarantined_at    TIMESTAMP NOT NULL
);  -- logical key (batch_id, kafka_topic, kafka_partition, kafka_offset)

CREATE TABLE IF NOT EXISTS batch_metadata (
    batch_id           VARCHAR   NOT NULL,
    status             VARCHAR   NOT NULL,
    triggered_by       VARCHAR   NOT NULL,
    started_at         TIMESTAMP NOT NULL,
    updated_at         TIMESTAMP NOT NULL,
    finished_at        TIMESTAMP,
    published_at       TIMESTAMP,
    committed_at       TIMESTAMP,
    offset_ranges      VARCHAR   NOT NULL,  -- JSON array of OffsetRange.to_dict()
    contract_versions  VARCHAR,             -- JSON {"customers": 1, ...}
    events_total       BIGINT,
    events_skipped     BIGINT,
    events_staged      BIGINT,
    events_quarantined BIGINT,
    events_applied     BIGINT,
    events_noop        BIGINT,
    max_source_ts      TIMESTAMP,
    gate_results       VARCHAR   NOT NULL,  -- JSON array of GateResult.to_dict(); "[]" initially
    step_durations_ms  VARCHAR   NOT NULL,  -- JSON {"extract": 812, ...}; "{}" initially
    error_message      VARCHAR
);  -- logical key (batch_id)

CREATE TABLE IF NOT EXISTS stg_customers (
    batch_id         VARCHAR   NOT NULL,
    kafka_topic      VARCHAR   NOT NULL,
    kafka_partition  BIGINT    NOT NULL,
    kafka_offset     BIGINT    NOT NULL,
    source_op        VARCHAR   NOT NULL,
    source_lsn       BIGINT    NOT NULL,
    source_ts        TIMESTAMP NOT NULL,
    event_ts         TIMESTAMP NOT NULL,
    is_snapshot      BOOLEAN   NOT NULL,
    contract_version BIGINT    NOT NULL,
    customer_id      BIGINT    NOT NULL,
    name             VARCHAR,
    email            VARCHAR,
    city             VARCHAR,
    tier             VARCHAR,
    updated_at       TIMESTAMP,
    staged_at        TIMESTAMP NOT NULL
);  -- logical key (batch_id, kafka_topic, kafka_partition, kafka_offset)

CREATE TABLE IF NOT EXISTS stg_products (
    batch_id         VARCHAR   NOT NULL,
    kafka_topic      VARCHAR   NOT NULL,
    kafka_partition  BIGINT    NOT NULL,
    kafka_offset     BIGINT    NOT NULL,
    source_op        VARCHAR   NOT NULL,
    source_lsn       BIGINT    NOT NULL,
    source_ts        TIMESTAMP NOT NULL,
    event_ts         TIMESTAMP NOT NULL,
    is_snapshot      BOOLEAN   NOT NULL,
    contract_version BIGINT    NOT NULL,
    product_id       BIGINT    NOT NULL,
    name             VARCHAR,
    category         VARCHAR,
    price            DECIMAL(18,2),
    updated_at       TIMESTAMP,
    staged_at        TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS stg_orders (
    batch_id         VARCHAR   NOT NULL,
    kafka_topic      VARCHAR   NOT NULL,
    kafka_partition  BIGINT    NOT NULL,
    kafka_offset     BIGINT    NOT NULL,
    source_op        VARCHAR   NOT NULL,
    source_lsn       BIGINT    NOT NULL,
    source_ts        TIMESTAMP NOT NULL,
    event_ts         TIMESTAMP NOT NULL,
    is_snapshot      BOOLEAN   NOT NULL,
    contract_version BIGINT    NOT NULL,
    order_id         BIGINT    NOT NULL,
    customer_id      BIGINT,
    product_id       BIGINT,
    quantity         BIGINT,
    status           VARCHAR,
    updated_at       TIMESTAMP,
    staged_at        TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_customer_scd2 (
    customer_sk       BIGINT    NOT NULL,
    customer_id       BIGINT    NOT NULL,
    name              VARCHAR,
    email             VARCHAR,
    city              VARCHAR,
    tier              VARCHAR,
    source_updated_at TIMESTAMP,
    valid_from        TIMESTAMP NOT NULL,
    valid_to          TIMESTAMP NOT NULL,
    is_current        BOOLEAN   NOT NULL,
    is_deleted        BOOLEAN   NOT NULL,
    row_hash          VARCHAR   NOT NULL,
    source_lsn        BIGINT    NOT NULL,
    source_op         VARCHAR   NOT NULL,
    created_batch_id  VARCHAR   NOT NULL,
    closed_batch_id   VARCHAR,
    loaded_at         TIMESTAMP NOT NULL
);  -- logical key (customer_sk); one is_current row per customer_id

CREATE TABLE IF NOT EXISTS dim_product_scd2 (
    product_sk        BIGINT    NOT NULL,
    product_id        BIGINT    NOT NULL,
    name              VARCHAR,
    category          VARCHAR,
    price             DECIMAL(18,2),
    source_updated_at TIMESTAMP,
    valid_from        TIMESTAMP NOT NULL,
    valid_to          TIMESTAMP NOT NULL,
    is_current        BOOLEAN   NOT NULL,
    is_deleted        BOOLEAN   NOT NULL,
    row_hash          VARCHAR   NOT NULL,
    source_lsn        BIGINT    NOT NULL,
    source_op         VARCHAR   NOT NULL,
    created_batch_id  VARCHAR   NOT NULL,
    closed_batch_id   VARCHAR,
    loaded_at         TIMESTAMP NOT NULL
);  -- logical key (product_sk); one is_current row per product_id

CREATE TABLE IF NOT EXISTS fact_orders (
    order_id         BIGINT        NOT NULL,
    customer_id      BIGINT,
    product_id       BIGINT,
    customer_sk      BIGINT,                 -- NULL until point-in-time resolved
    product_sk       BIGINT,                 -- NULL until point-in-time resolved
    quantity         BIGINT,
    status           VARCHAR,
    unit_price       DECIMAL(18,2),          -- product price valid at order_placed_at
    order_amount     DECIMAL(18,2),          -- quantity * unit_price
    order_placed_at  TIMESTAMP     NOT NULL,
    order_updated_at TIMESTAMP     NOT NULL,
    is_deleted       BOOLEAN       NOT NULL,
    source_lsn       BIGINT        NOT NULL,
    source_op        VARCHAR       NOT NULL,
    batch_id         VARCHAR       NOT NULL, -- last batch that changed the row
    loaded_at        TIMESTAMP     NOT NULL
);  -- logical key (order_id)

CREATE TABLE IF NOT EXISTS mart_revenue_by_tier_daily (
    order_date           DATE          NOT NULL,
    customer_tier        VARCHAR       NOT NULL,  -- bronze|silver|gold|unknown
    orders_count         BIGINT        NOT NULL,
    units_sold           BIGINT        NOT NULL,
    revenue              DECIMAL(18,2) NOT NULL,
    orders_missing_price BIGINT        NOT NULL,
    built_at             TIMESTAMP     NOT NULL,
    batch_id             VARCHAR       NOT NULL
);  -- logical key (order_date, customer_tier)
```

`TableSchema` metadata for BigQuery:

| Table | partition_by | cluster_by |
|---|---|---|
| raw_cdc_events | extracted_at | kafka_topic, batch_id |
| quarantine_events | quarantined_at | entity, batch_id |
| batch_metadata | — | status |
| stg_customers / stg_products / stg_orders | staged_at | batch_id |
| dim_customer_scd2 | — | customer_id |
| dim_product_scd2 | — | product_id |
| fact_orders | order_placed_at | customer_id, product_id |
| mart_revenue_by_tier_daily | order_date | customer_tier |

### 6.2 BigQuery differences (implemented in `bigquery_adapter.py`)

1. Tables are created with `client.create_table(Table(..., schema=to_bq_schema(t)), exists_ok=True)`,
   `TimePartitioning(type_="DAY", field=partition_by)` and `clustering_fields=list(cluster_by)`.
   The dataset is created with `exists_ok=True` in `bq_location`.
2. `qualify(t)` returns `` `project.dataset.t` ``. Parameters stay `@name` with typed
   `ScalarQueryParameter`s: int→INT64, str→STRING, bool→BOOL, Decimal→NUMERIC, datetime→TIMESTAMP,
   date→DATE. `fetch_by_keys` uses `ArrayQueryParameter("keys", "INT64", keys)` and `IN UNNEST(@keys)`.
3. `insert_rows` is a **load job** (`load_table_from_json`, `WRITE_APPEND`, explicit schema), never
   streaming inserts — so rows are immediately visible to DML and there is no streaming buffer.
   Values are JSON-encoded: Decimal → string, datetime → ISO-8601 with `Z`, date → ISO date.
4. `publish` loads each ChangeSet into `_chg_<table>_<batch_id>` (WRITE_TRUNCATE, 1-day expiration),
   then runs one multi-statement transaction script (`build_publish_script`), then drops the
   `_chg_` tables. Checks become `IF (SELECT violations FROM (<check>)) > 0 THEN RAISE USING MESSAGE
   = 'INVARIANT_FAILED:<check_id>'; END IF;` and the adapter maps that message to
   `InvariantViolationError`.
5. `DELETE` must have a `WHERE`; templates already use `WHERE TRUE` for full deletes.
6. Quota to respect: 1,500 load jobs per table per day → batches every 5 minutes (~288/day) leave
   headroom; do not schedule faster than every 2 minutes on BigQuery.
