from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from builders import make_stg_row

from cdc_pipeline.transform.facts import compute_fact_order_changes
from cdc_pipeline.types import ChangeCounters, ChangeSet
from cdc_pipeline.warehouse.schema import TABLES

BATCH = "b_20261209T101500_3fa9c2"
EARLIER = "b_20261201T000000_a1b2c3"
LOADED = datetime(2026, 12, 9, 10, 15, tzinfo=UTC)


def at(hour: int, minute: int = 0) -> datetime:
    return datetime(2026, 12, 9, hour, minute, tzinfo=UTC)


def stg(
    op: str, key: int, lsn: int, ts: datetime, offset: int = 0, **values: Any
) -> dict[str, Any]:
    return dict(make_stg_row("orders", op, key, lsn, ts, offset, **values))


def fact(order_id: int, lsn: int, **values: Any) -> dict[str, Any]:
    """A fact_orders row that an earlier batch published and publish has since resolved."""
    row: dict[str, Any] = {
        "order_id": order_id,
        "customer_id": 1,
        "product_id": 1,
        "customer_sk": 111,
        "product_sk": 222,
        "quantity": 2,
        "status": "placed",
        "unit_price": Decimal("20.00"),
        "order_amount": Decimal("40.00"),
        "order_placed_at": at(9, 0),
        "order_updated_at": at(9, 0),
        "is_deleted": False,
        "source_lsn": lsn,
        "source_op": "c",
        "batch_id": EARLIER,
        "loaded_at": at(9, 5),
    }
    row.update(values)
    assert set(row) == set(TABLES["fact_orders"].column_names)
    return row


def run(
    staged: list[dict[str, Any]], existing: list[dict[str, Any]] | None = None
) -> tuple[list[dict[str, Any]], ChangeCounters]:
    changes, counters = compute_fact_order_changes(staged, existing or [], BATCH, LOADED)
    assert (changes.table, changes.key_column, changes.mode) == (
        "fact_orders",
        "order_id",
        "upsert",
    )
    assert isinstance(changes, ChangeSet)
    for row in changes.rows:
        assert set(row) == set(TABLES["fact_orders"].column_names)
    return [dict(row) for row in changes.rows], counters


def counted(
    applied: int = 0, stale: int = 0, no_change: int = 0, unknown: int = 0
) -> ChangeCounters:
    return ChangeCounters(applied, stale, no_change, unknown)


def test_new_order() -> None:
    [row], counters = run([stg("c", 7, 100, at(10, 0), customer_id=42, product_id=5, quantity=3)])
    assert row == {
        "order_id": 7,
        "customer_id": 42,
        "product_id": 5,
        "customer_sk": None,
        "product_sk": None,
        "quantity": 3,
        "status": "placed",
        "unit_price": None,
        "order_amount": None,
        "order_placed_at": at(10, 0),
        "order_updated_at": at(10, 0),
        "is_deleted": False,
        "source_lsn": 100,
        "source_op": "c",
        "batch_id": BATCH,
        "loaded_at": LOADED,
    }
    assert counters == counted(applied=1)


def test_a_snapshot_order_is_placed_at_its_updated_at() -> None:
    [row], _ = run([stg("r", 7, 100, at(8, 0))])
    assert (row["order_placed_at"], row["source_op"]) == (at(8, 0), "r")


def test_status_update_keeps_placed_at_and_resolved_keys() -> None:
    [row], counters = run([stg("u", 7, 200, at(10, 0), status="paid")], [fact(7, 100)])
    assert row == fact(
        7,
        200,
        status="paid",
        order_updated_at=at(10, 0),
        source_op="u",
        batch_id=BATCH,
        loaded_at=LOADED,
    )
    assert (row["order_placed_at"], row["customer_sk"], row["unit_price"]) == (
        at(9, 0),
        111,
        Decimal("20.00"),
    )
    assert counters == counted(applied=1)


def test_quantity_change_recomputes_the_amount_from_the_existing_price() -> None:
    [row], _ = run([stg("u", 7, 200, at(10, 0), quantity=5)], [fact(7, 100)])
    assert (row["quantity"], row["unit_price"], row["order_amount"]) == (
        5,
        Decimal("20.00"),
        Decimal("100.00"),
    )


def test_quantity_change_without_a_price_stays_unknown() -> None:
    unpriced = fact(7, 100, unit_price=None, order_amount=None, product_sk=None)
    [row], _ = run([stg("u", 7, 200, at(10, 0), quantity=5)], [unpriced])
    assert row["order_amount"] is None


def test_customer_change_resets_only_the_customer_key() -> None:
    [row], _ = run([stg("u", 7, 200, at(10, 0), customer_id=9)], [fact(7, 100)])
    assert (row["customer_id"], row["customer_sk"]) == (9, None)
    assert (row["product_sk"], row["unit_price"], row["order_amount"]) == (
        222,
        Decimal("20.00"),
        Decimal("40.00"),
    )


def test_product_change_resets_the_product_key_and_price() -> None:
    [row], _ = run([stg("u", 7, 200, at(10, 0), product_id=6)], [fact(7, 100)])
    assert (row["product_id"], row["product_sk"], row["unit_price"], row["order_amount"]) == (
        6,
        None,
        None,
        None,
    )
    assert row["customer_sk"] == 111


def test_delete() -> None:
    [row], counters = run([stg("d", 7, 200, at(10, 0))], [fact(7, 100)])
    assert row == fact(
        7,
        200,
        is_deleted=True,
        order_updated_at=at(10, 0),
        source_op="d",
        batch_id=BATCH,
        loaded_at=LOADED,
    )
    assert counters == counted(applied=1)


def test_delete_of_an_unknown_order() -> None:
    rows, counters = run([stg("d", 7, 200, at(10, 0))])
    assert rows == [] and counters == counted(unknown=1)


def test_double_delete_and_recreate() -> None:
    rows, counters = run(
        [stg("d", 7, 200, at(10, 0)), stg("d", 7, 300, at(10, 1), 1)], [fact(7, 100)]
    )
    assert len(rows) == 1 and counters == counted(applied=1, no_change=1)
    back, _ = run([stg("u", 7, 400, at(10, 5))], rows)
    assert (back[0]["is_deleted"], back[0]["order_updated_at"], back[0]["order_placed_at"]) == (
        False,
        at(10, 5),
        at(9, 0),
    )


def test_stale_event() -> None:
    rows, counters = run(
        [
            stg("u", 7, 100, at(10, 0), status="paid"),
            stg("u", 7, 50, at(10, 1), 1, status="shipped"),
        ],
        [fact(7, 100)],
    )
    assert rows == [] and counters == counted(stale=2)


def test_touch_only_update_is_no_change() -> None:
    rows, counters = run([stg("u", 7, 200, at(10, 0))], [fact(7, 100)])
    assert rows == [] and counters == counted(no_change=1)


def test_several_events_for_one_order_in_a_batch() -> None:
    events = [
        stg("u", 7, 300, at(10, 20), 3, status="shipped"),
        stg("c", 7, 100, at(10, 0), 1),
        stg("u", 7, 200, at(10, 10), 2, status="paid"),
    ]
    rows, counters = run(events)
    [row] = rows  # once, in its final state
    assert (row["status"], row["source_lsn"], row["order_placed_at"], row["order_updated_at"]) == (
        "shipped",
        300,
        at(10, 0),
        at(10, 20),
    )
    assert counters == counted(applied=3)


def test_orders_are_independent() -> None:
    rows, counters = run(
        [stg("u", 1, 300, at(10, 0), status="paid"), stg("u", 2, 50, at(10, 1))],
        [fact(1, 100), fact(2, 100)],
    )
    assert [r["order_id"] for r in rows] == [1] and counters == counted(applied=1, stale=1)


def test_lsn_decides_the_order_not_the_kafka_offset() -> None:
    events = [
        stg("u", 7, 200, at(10, 10), 5, status="paid"),
        stg("c", 7, 100, at(10, 0), 9),
    ]
    [row], counters = run(events)
    assert (row["status"], row["source_lsn"], row["order_placed_at"]) == ("paid", 200, at(10, 0))
    assert counters == counted(applied=2)
