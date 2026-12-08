"""schema.py must stay identical to the DDL written in docs/INTERFACES.md §6.1."""

from __future__ import annotations

import re
from dataclasses import fields
from pathlib import Path

import duckdb

from cdc_pipeline.types import BatchRecord, RawEvent
from cdc_pipeline.warehouse.schema import (
    CONTRACT_TO_LOGICAL,
    STAGING_TABLES,
    TABLES,
    duckdb_ddl,
)

INTERFACES = (Path(__file__).resolve().parents[2] / "docs" / "INTERFACES.md").read_text()
SQL_BLOCK = INTERFACES.split("### 6.1 DuckDB DDL")[1].split("```sql")[1].split("```")[0]


def documented() -> dict[str, str]:
    without_comments = re.sub(r"--[^\n]*", "", SQL_BLOCK)
    statements = re.findall(r"CREATE TABLE IF NOT EXISTS (\w+) (\(.*?\));", without_comments, re.S)
    return {name: f"CREATE TABLE IF NOT EXISTS {name} {body};" for name, body in statements}


def normalised(sql: str) -> str:
    return re.sub(r"\s*,\s*", ", ", " ".join(sql.split()))


def test_same_tables_in_creation_order() -> None:
    assert list(TABLES) == list(documented())
    assert len(TABLES) == 10


def test_ddl_matches_the_document_for_every_table() -> None:
    for name, expected in documented().items():
        assert normalised(duckdb_ddl(TABLES[name])) == normalised(expected), name


def test_ddl_runs_in_duckdb() -> None:
    with duckdb.connect(":memory:") as db:
        for table in TABLES.values():
            db.execute(duckdb_ddl(table))
            columns = db.execute(f"DESCRIBE {table.name}").fetchall()
            assert tuple(row[0] for row in columns) == table.column_names


def test_keys_partitions_and_clusters() -> None:
    event_key = ("batch_id", "kafka_topic", "kafka_partition", "kafka_offset")
    expected = {
        "raw_cdc_events": (event_key, "extracted_at", ("kafka_topic", "batch_id")),
        "quarantine_events": (event_key, "quarantined_at", ("entity", "batch_id")),
        "batch_metadata": (("batch_id",), None, ("status",)),
        "stg_customers": (event_key, "staged_at", ("batch_id",)),
        "stg_products": (event_key, "staged_at", ("batch_id",)),
        "stg_orders": (event_key, "staged_at", ("batch_id",)),
        "dim_customer_scd2": (("customer_sk",), None, ("customer_id",)),
        "dim_product_scd2": (("product_sk",), None, ("product_id",)),
        "fact_orders": (("order_id",), "order_placed_at", ("customer_id", "product_id")),
        "mart_revenue_by_tier_daily": (
            ("order_date", "customer_tier"),
            "order_date",
            ("customer_tier",),
        ),
    }
    actual = {n: (t.logical_key, t.partition_by, t.cluster_by) for n, t in TABLES.items()}
    assert actual == expected


def test_shared_types_match_their_tables() -> None:
    assert tuple(f.name for f in fields(RawEvent)) == TABLES["raw_cdc_events"].column_names
    assert tuple(f.name for f in fields(BatchRecord)) == TABLES["batch_metadata"].column_names
    assert {e: f"stg_{e}" for e in ("customers", "products", "orders")} == STAGING_TABLES
    assert CONTRACT_TO_LOGICAL == {
        "integer": "int",
        "string": "string",
        "decimal": "decimal",
        "timestamp": "timestamp",
        "boolean": "bool",
    }
