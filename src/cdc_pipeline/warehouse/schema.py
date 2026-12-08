"""Every warehouse table, defined once (docs/INTERFACES.md §6).

`partition_by` and `cluster_by` are used by BigQuery only. No table has an enforced key; the
`logical_key` is checked by audits.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from cdc_pipeline.types import Entity

LogicalType = Literal["int", "string", "decimal", "timestamp", "bool", "date"]
_DUCKDB_TYPES: dict[LogicalType, str] = {
    "int": "BIGINT",
    "string": "VARCHAR",
    "decimal": "DECIMAL(18,2)",
    "timestamp": "TIMESTAMP",
    "bool": "BOOLEAN",
    "date": "DATE",
}


@dataclass(frozen=True)
class Column:
    name: str
    type: LogicalType
    nullable: bool = True


@dataclass(frozen=True)
class TableSchema:
    name: str
    columns: tuple[Column, ...]
    logical_key: tuple[str, ...]  # documented uniqueness, checked by audits, NOT enforced
    partition_by: str | None = None  # BigQuery DAY partition column
    cluster_by: tuple[str, ...] = ()  # BigQuery clustering

    @property
    def column_names(self) -> tuple[str, ...]:
        return tuple(column.name for column in self.columns)


def _columns(spec: str) -> tuple[Column, ...]:
    """One column per line: `name type` (nullable) or `name type!` (NOT NULL)."""
    columns = []
    for line in spec.strip().splitlines():
        name, kind = line.split()
        columns.append(Column(name, kind.rstrip("!"), not kind.endswith("!")))  # type: ignore[arg-type]
    return tuple(columns)


_EVENT_KEY = ("batch_id", "kafka_topic", "kafka_partition", "kafka_offset")
_EVENT_POSITION = """
batch_id string!
kafka_topic string!
kafka_partition int!
kafka_offset int!
"""


def _staging(name: str, attributes: str) -> TableSchema:
    spec = (
        _EVENT_POSITION
        + """source_op string!
source_lsn int!
source_ts timestamp!
event_ts timestamp!
is_snapshot bool!
contract_version int!
"""
        + attributes.strip()
        + "\nupdated_at timestamp\nstaged_at timestamp!"
    )
    return TableSchema(name, _columns(spec), _EVENT_KEY, "staged_at", ("batch_id",))


def _dimension(entity: str, attributes: str) -> TableSchema:
    spec = (
        f"{entity}_sk int!\n{entity}_id int!\n"
        + attributes.strip()
        + """
source_updated_at timestamp
valid_from timestamp!
valid_to timestamp!
is_current bool!
is_deleted bool!
row_hash string!
source_lsn int!
source_op string!
created_batch_id string!
closed_batch_id string
loaded_at timestamp!"""
    )
    return TableSchema(
        f"dim_{entity}_scd2", _columns(spec), (f"{entity}_sk",), None, (f"{entity}_id",)
    )


_TABLE_LIST: tuple[TableSchema, ...] = (
    TableSchema(
        "raw_cdc_events",
        _columns(
            _EVENT_POSITION
            + """kafka_timestamp timestamp
message_key string
message_value string
extracted_at timestamp!"""
        ),
        _EVENT_KEY,
        "extracted_at",
        ("kafka_topic", "batch_id"),
    ),
    TableSchema(
        "quarantine_events",
        _columns(
            _EVENT_POSITION
            + """entity string
source_op string
primary_key_value string
source_lsn int
contract_version int
violation_rules string!
violations string!
message_value string
quarantined_at timestamp!"""
        ),
        _EVENT_KEY,
        "quarantined_at",
        ("entity", "batch_id"),
    ),
    TableSchema(
        "batch_metadata",
        _columns("""
batch_id string!
status string!
triggered_by string!
started_at timestamp!
updated_at timestamp!
finished_at timestamp
published_at timestamp
committed_at timestamp
offset_ranges string!
contract_versions string
events_total int
events_skipped int
events_staged int
events_quarantined int
events_applied int
events_noop int
max_source_ts timestamp
gate_results string!
step_durations_ms string!
error_message string"""),
        ("batch_id",),
        None,
        ("status",),
    ),
    _staging(
        "stg_customers", "customer_id int!\nname string\nemail string\ncity string\ntier string"
    ),
    _staging("stg_products", "product_id int!\nname string\ncategory string\nprice decimal"),
    _staging(
        "stg_orders",
        "order_id int!\ncustomer_id int\nproduct_id int\nquantity int\nstatus string",
    ),
    _dimension("customer", "name string\nemail string\ncity string\ntier string"),
    _dimension("product", "name string\ncategory string\nprice decimal"),
    TableSchema(
        "fact_orders",
        _columns("""
order_id int!
customer_id int
product_id int
customer_sk int
product_sk int
quantity int
status string
unit_price decimal
order_amount decimal
order_placed_at timestamp!
order_updated_at timestamp!
is_deleted bool!
source_lsn int!
source_op string!
batch_id string!
loaded_at timestamp!"""),
        ("order_id",),
        "order_placed_at",
        ("customer_id", "product_id"),
    ),
    TableSchema(
        "mart_revenue_by_tier_daily",
        _columns("""
order_date date!
customer_tier string!
orders_count int!
units_sold int!
revenue decimal!
orders_missing_price int!
built_at timestamp!
batch_id string!"""),
        ("order_date", "customer_tier"),
        "order_date",
        ("customer_tier",),
    ),
)

# insertion order = creation order
TABLES: dict[str, TableSchema] = {table.name: table for table in _TABLE_LIST}
STAGING_TABLES: dict[Entity, str] = {
    "customers": "stg_customers",
    "products": "stg_products",
    "orders": "stg_orders",
}
CONTRACT_TO_LOGICAL: dict[str, LogicalType] = {
    "integer": "int",
    "string": "string",
    "decimal": "decimal",
    "timestamp": "timestamp",
    "boolean": "bool",
}


def duckdb_ddl(table: TableSchema) -> str:
    width = max(len(column.name) for column in table.columns)
    lines = []
    for column in table.columns:
        line = f"    {column.name:<{width}} {_DUCKDB_TYPES[column.type]}"
        lines.append(line if column.nullable else f"{line} NOT NULL")
    body = ",\n".join(lines)
    return f"CREATE TABLE IF NOT EXISTS {table.name} (\n{body}\n);"
