"""Behaviour every warehouse backend must have.

Only the adapter interface and templates are used here, so the same tests fit both backends.
The `bigquery` runs are opt-in (marker `bigquery`, RUN_BQ_TESTS=1, BQ_PROJECT) and create and
delete a dataset `cdc_test_<random6>`.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import pytest

from cdc_pipeline.errors import InvariantViolationError, WarehouseError
from cdc_pipeline.types import ChangeSet, InvariantCheck, Row
from cdc_pipeline.warehouse.base import WarehouseAdapter
from cdc_pipeline.warehouse.duckdb_adapter import DuckDBWarehouse
from cdc_pipeline.warehouse.schema import TABLES, LogicalType
from cdc_pipeline.warehouse.sql_templates import select_batch_rows

NOW = datetime(2026, 12, 9, 10, 0, 0, 123456, tzinfo=UTC)
_DEFAULTS: dict[LogicalType, Any] = {
    "int": 0,
    "string": "x",
    "decimal": Decimal("0.00"),
    "timestamp": NOW,
    "bool": False,
    "date": date(2026, 12, 9),
}


def _bigquery_settings() -> tuple[str, str]:
    """Live BigQuery tests are opt-in: RUN_BQ_TESTS=1 and a project to run them in."""
    project = os.environ.get("BQ_PROJECT")
    if os.environ.get("RUN_BQ_TESTS") != "1" or not project:
        pytest.skip("set RUN_BQ_TESTS=1 and BQ_PROJECT to run against BigQuery")
    return project, os.environ.get("BQ_LOCATION", "US")


@pytest.fixture(scope="module")
def bigquery_warehouse() -> Iterator[WarehouseAdapter]:
    """One scratch dataset for the module (tables are emptied between tests), deleted afterwards."""
    from cdc_pipeline.warehouse.bigquery_adapter import BigQueryWarehouse

    project, location = _bigquery_settings()
    dataset = f"cdc_test_{uuid.uuid4().hex[:6]}"
    adapter = BigQueryWarehouse(project, dataset, location)
    try:
        adapter.create_tables()
        yield adapter
    finally:
        adapter._client.delete_dataset(dataset, delete_contents=True, not_found_ok=True)
        adapter.close()


@pytest.fixture(
    params=["duckdb", pytest.param("bigquery", marks=pytest.mark.bigquery)],
)
def warehouse(request: pytest.FixtureRequest) -> Iterator[WarehouseAdapter]:
    if request.param == "bigquery":
        adapter: WarehouseAdapter = request.getfixturevalue("bigquery_warehouse")
        for name in TABLES:
            adapter.execute(f"TRUNCATE TABLE {{{name}}}")
        yield adapter
        return
    with DuckDBWarehouse(":memory:") as duckdb_adapter:
        duckdb_adapter.create_tables()
        yield duckdb_adapter


def make_row(table: str, **values: Any) -> Row:
    """A full row: nullable columns None, required ones a placeholder."""
    columns = TABLES[table].columns
    row = {c.name: None if c.nullable else _DEFAULTS[c.type] for c in columns}
    assert set(values) <= set(row), "unknown column in test data"
    return {**row, **values}


def order(order_id: int, **values: Any) -> Row:
    return make_row("fact_orders", order_id=order_id, **{"status": "placed", **values})


def rows(warehouse: WarehouseAdapter, table: str, order_by: str) -> list[dict[str, Any]]:
    return warehouse.query(f"SELECT * FROM {{{table}}} ORDER BY {order_by}")


def snapshot(warehouse: WarehouseAdapter) -> list[Any]:
    return [
        rows(warehouse, "fact_orders", "order_id"),
        rows(warehouse, "batch_metadata", "batch_id"),
        rows(warehouse, "dim_customer_scd2", "customer_sk"),
    ]


def seed_orders(warehouse: WarehouseAdapter) -> None:
    warehouse.insert_rows("fact_orders", [order(1, quantity=1), order(2, quantity=2)])
    warehouse.insert_rows("batch_metadata", [make_row("batch_metadata", batch_id="b1")])


def upsert(*new_rows: Row) -> ChangeSet:
    return ChangeSet("fact_orders", "order_id", new_rows)


def check(check_id: str, condition: str) -> InvariantCheck:
    sql = f"SELECT COUNT(*) AS violations FROM {{fact_orders}} WHERE {condition}"
    return InvariantCheck(check_id, check_id, sql)


def test_create_tables_is_repeatable_and_complete(warehouse: WarehouseAdapter) -> None:
    warehouse.create_tables()
    for name, table in TABLES.items():
        warehouse.insert_rows(name, [make_row(name)])
        [stored] = warehouse.query(f"SELECT * FROM {{{name}}}")
        assert tuple(stored) == table.column_names


def test_values_round_trip(warehouse: WarehouseAdapter) -> None:
    india = timezone(timedelta(hours=5, minutes=30))
    fact = order(
        7,
        customer_id=2**40,
        status="paid",
        unit_price=Decimal("19.99"),
        is_deleted=True,
        order_placed_at=NOW.astimezone(india),
        customer_sk=None,
    )
    mart = make_row("mart_revenue_by_tier_daily", order_date=date(2026, 1, 31))
    assert warehouse.insert_rows("fact_orders", [fact]) == 1
    warehouse.insert_rows("mart_revenue_by_tier_daily", [mart])
    [stored] = warehouse.query("SELECT * FROM {fact_orders}")
    assert stored == {**fact, "order_placed_at": NOW}
    assert stored["order_placed_at"].tzinfo is UTC
    assert isinstance(stored["unit_price"], Decimal)
    assert stored["is_deleted"] is True and stored["customer_sk"] is None
    [saved] = warehouse.query("SELECT order_date FROM {mart_revenue_by_tier_daily}")
    assert saved["order_date"] == date(2026, 1, 31)


def test_parameters_of_every_type(warehouse: WarehouseAdapter) -> None:
    warehouse.insert_rows(
        "fact_orders", [order(1, unit_price=Decimal("5.50"), order_placed_at=NOW)]
    )
    found = warehouse.query(
        "SELECT order_id FROM {fact_orders} WHERE order_id = @id AND status = @status "
        "AND is_deleted = @deleted AND unit_price = @price AND order_placed_at = @at "
        "AND CAST(order_placed_at AS DATE) = @day",
        {
            "id": 1,
            "status": "placed",
            "deleted": False,
            "price": Decimal("5.50"),
            "at": NOW,
            "day": date(2026, 12, 9),
        },
    )
    assert found == [{"order_id": 1}]


def test_execute_returns_the_affected_count(warehouse: WarehouseAdapter) -> None:
    seed_orders(warehouse)
    update = "UPDATE {fact_orders} SET status = @status WHERE quantity >= @least"
    assert warehouse.execute(update, {"status": "paid", "least": 1}) == 2
    assert warehouse.execute("DELETE FROM {fact_orders} WHERE order_id = 99") == 0


@pytest.mark.parametrize(
    "bad",
    [
        {k: v for k, v in order(1).items() if k != "status"},
        {**order(1), "colour": "red"},
    ],
)
def test_wrong_columns_are_rejected(warehouse: WarehouseAdapter, bad: Row) -> None:
    with pytest.raises(ValueError, match="wrong columns"):
        warehouse.insert_rows("fact_orders", [order(2), bad])
    assert rows(warehouse, "fact_orders", "order_id") == []


def test_unknown_table_is_rejected(warehouse: WarehouseAdapter) -> None:
    with pytest.raises(ValueError, match="unknown table"):
        warehouse.insert_rows("nope", [{}])
    with pytest.raises(ValueError, match="unknown table"):
        warehouse.delete_batch_rows("nope", "b1")


def test_insert_nothing(warehouse: WarehouseAdapter) -> None:
    assert warehouse.insert_rows("fact_orders", []) == 0


def staged(batch_id: str, offset: int) -> Row:
    return make_row("raw_cdc_events", batch_id=batch_id, kafka_offset=offset)


def test_replace_batch_rows_is_idempotent(warehouse: WarehouseAdapter) -> None:
    warehouse.insert_rows("raw_cdc_events", [staged("other", 9)])
    batch = [staged("b1", 1), staged("b1", 0)]
    assert warehouse.replace_batch_rows("raw_cdc_events", "b1", batch) == 2
    assert warehouse.replace_batch_rows("raw_cdc_events", "b1", batch) == 2
    mine = warehouse.query(select_batch_rows("raw_cdc_events"), {"batch_id": "b1"})
    assert [row["kafka_offset"] for row in mine] == [0, 1]
    assert warehouse.delete_batch_rows("raw_cdc_events", "b1") == 2
    assert warehouse.delete_batch_rows("raw_cdc_events", "b1") == 0
    assert [r["batch_id"] for r in rows(warehouse, "raw_cdc_events", "batch_id")] == ["other"]


def version(customer_sk: int, customer_id: int, is_current: bool) -> Row:
    return make_row(
        "dim_customer_scd2",
        customer_sk=customer_sk,
        customer_id=customer_id,
        is_current=is_current,
    )


def test_fetch_by_keys(warehouse: WarehouseAdapter) -> None:
    warehouse.insert_rows(
        "dim_customer_scd2", [version(1, 10, False), version(2, 10, True), version(3, 11, True)]
    )

    def fetch(keys: list[int], current_only: bool = False) -> list[int]:
        found = warehouse.fetch_by_keys("dim_customer_scd2", "customer_id", keys, current_only)
        return sorted(row["customer_sk"] for row in found)

    assert fetch([10]) == [1, 2]
    assert fetch([10], current_only=True) == [2]
    assert fetch([10, 11, 99], current_only=True) == [2, 3]
    assert fetch([]) == []
    with pytest.raises(ValueError):
        warehouse.fetch_by_keys("dim_customer_scd2", "nope", [1])
    with pytest.raises(ValueError):
        warehouse.fetch_by_keys("fact_orders", "order_id", [1], current_only=True)


def statuses(warehouse: WarehouseAdapter) -> dict[int, str]:
    return {r["order_id"]: r["status"] for r in rows(warehouse, "fact_orders", "order_id")}


def test_publish_upsert_replaces_only_the_listed_keys(warehouse: WarehouseAdapter) -> None:
    seed_orders(warehouse)
    warehouse.publish([upsert(order(2, status="paid"), order(3, status="placed"))], [], [], {})
    assert statuses(warehouse) == {1: "placed", 2: "paid", 3: "placed"}
    assert len(rows(warehouse, "fact_orders", "order_id")) == 3


def test_publish_replace_mode_empties_the_table_first(warehouse: WarehouseAdapter) -> None:
    seed_orders(warehouse)
    replacement = ChangeSet("fact_orders", "order_id", (order(5),), mode="replace")
    warehouse.publish([replacement], [], [], {})
    assert statuses(warehouse) == {5: "placed"}
    warehouse.publish([ChangeSet("fact_orders", "order_id", (), mode="replace")], [], [], {})
    assert statuses(warehouse) == {}


def test_publish_statements_see_the_new_rows(warehouse: WarehouseAdapter) -> None:
    seed_orders(warehouse)
    warehouse.publish(
        [upsert(order(3, quantity=7))],
        [
            "UPDATE {fact_orders} SET status = @status WHERE quantity = @quantity",
            "UPDATE {batch_metadata} SET status = "
            "(SELECT status FROM {fact_orders} WHERE order_id = 3) WHERE batch_id = @batch_id",
        ],
        [check("passes", "status = 'nothing'")],
        {"status": "seen", "quantity": 7, "batch_id": "b1"},
    )
    assert statuses(warehouse)[3] == "seen"
    assert rows(warehouse, "batch_metadata", "batch_id")[0]["status"] == "seen"


MARK = "UPDATE {batch_metadata} SET status = 'PUBLISHED' WHERE batch_id = @batch_id"
CHANGES = [
    upsert(order(2, status="paid"), order(3)),
    ChangeSet("dim_customer_scd2", "customer_sk", (version(1, 10, True),)),
]


def test_failing_check_rolls_everything_back(warehouse: WarehouseAdapter) -> None:
    seed_orders(warehouse)
    before = snapshot(warehouse)
    with pytest.raises(InvariantViolationError) as error:
        warehouse.publish(
            CHANGES,
            [MARK],
            [check("X", "order_id = 3"), check("fine", "FALSE")],
            {"batch_id": "b1"},
        )
    assert error.value.check_ids == ("X",)
    assert snapshot(warehouse) == before
    warehouse.publish(CHANGES, [MARK], [], {"batch_id": "b1"})  # the connection still works
    assert snapshot(warehouse) != before


@pytest.mark.parametrize(
    ("change_sets", "statements"),
    [
        (CHANGES, [MARK, "UPDATE {fact_orders} SET no_such_column = 1"]),
        (CHANGES, [MARK, "UPDATE {fact_orders} SET quantity = @missing"]),
        ([*CHANGES, upsert({"order_id": 1})], [MARK]),
        ([*CHANGES, upsert(order(4, quantity="many"))], [MARK]),
    ],
)
def test_any_failure_rolls_everything_back(
    warehouse: WarehouseAdapter, change_sets: list[ChangeSet], statements: list[str]
) -> None:
    seed_orders(warehouse)
    before = snapshot(warehouse)
    with pytest.raises(WarehouseError) as error:
        warehouse.publish(change_sets, statements, [], {"batch_id": "b1"})
    assert not isinstance(error.value, InvariantViolationError)
    assert error.value.__cause__ is not None
    assert snapshot(warehouse) == before
    warehouse.publish(CHANGES, [MARK], [], {"batch_id": "b1"})


def test_publish_twice_gives_the_same_result(warehouse: WarehouseAdapter) -> None:
    seed_orders(warehouse)
    warehouse.publish(CHANGES, [MARK], [], {"batch_id": "b1"})
    once = snapshot(warehouse)
    warehouse.publish(CHANGES, [MARK], [], {"batch_id": "b1"})
    assert snapshot(warehouse) == once


MART = (
    "SELECT CAST(order_placed_at AS DATE), 'gold', COUNT(*), SUM(quantity), "
    "SUM(order_amount), 0, @built_at, @batch_id FROM {fact_orders} GROUP BY 1"
)


def test_replace_table_swaps_the_content(warehouse: WarehouseAdapter) -> None:
    warehouse.insert_rows("fact_orders", [order(1, quantity=2, order_amount=Decimal("10.00"))])
    warehouse.insert_rows("mart_revenue_by_tier_daily", [make_row("mart_revenue_by_tier_daily")])
    params = {"built_at": NOW, "batch_id": "b2"}
    assert warehouse.replace_table("mart_revenue_by_tier_daily", MART, params) == 1
    [mart] = warehouse.query("SELECT * FROM {mart_revenue_by_tier_daily}")
    assert (mart["units_sold"], mart["revenue"], mart["batch_id"]) == (2, Decimal("10.00"), "b2")
    assert mart["built_at"] == NOW


def test_replace_table_keeps_the_old_content_on_failure(warehouse: WarehouseAdapter) -> None:
    warehouse.insert_rows("mart_revenue_by_tier_daily", [make_row("mart_revenue_by_tier_daily")])
    before = warehouse.query("SELECT * FROM {mart_revenue_by_tier_daily}")
    with pytest.raises(WarehouseError):
        warehouse.replace_table("mart_revenue_by_tier_daily", "SELECT nope FROM {fact_orders}", {})
    assert warehouse.query("SELECT * FROM {mart_revenue_by_tier_daily}") == before


def test_bad_sql_raises_warehouse_error(warehouse: WarehouseAdapter) -> None:
    with pytest.raises(WarehouseError):
        warehouse.query("SELECT nope FROM {fact_orders}")
    with pytest.raises(KeyError):
        warehouse.query("SELECT * FROM {no_such_table}")
