from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pytest
from builders import make_stg_row

from cdc_pipeline.contracts import ContractRegistry
from cdc_pipeline.errors import ContractError
from cdc_pipeline.timeutil import EPOCH_START, OPEN_END
from cdc_pipeline.transform.hashing import row_hash, surrogate_key
from cdc_pipeline.transform.scd2 import (
    DimSpec,
    apply_changes_in_memory,
    compute_scd2_changes,
    dim_spec_for,
)
from cdc_pipeline.types import ChangeCounters, ChangeSet
from cdc_pipeline.warehouse.schema import TABLES

BATCH = "b_20261209T101500_3fa9c2"
EARLIER = "b_20261201T000000_a1b2c3"
LOADED = datetime(2026, 12, 9, 10, 15, tzinfo=UTC)
TRACKED = ("name", "email", "city", "tier")
CUSTOMERS = DimSpec("customers", "dim_customer_scd2", "customer_sk", "customer_id", TRACKED)
PRODUCTS = DimSpec(
    "products", "dim_product_scd2", "product_sk", "product_id", ("name", "category", "price")
)


def at(hour: int, minute: int = 0, day: int = 9, month: int = 12) -> datetime:
    return datetime(2026, month, day, hour, minute, tzinfo=UTC)


def sk(customer_id: int, lsn: int) -> int:
    return surrogate_key("customers", customer_id, lsn)


def customer(
    op: str, key: int, lsn: int, ts: datetime, offset: int = 0, **v: Any
) -> dict[str, Any]:
    return dict(make_stg_row("customers", op, key, lsn, ts, offset, **v))


def version(key: int, lsn: int, **values: Any) -> dict[str, Any]:
    """A dim_customer_scd2 row; `values` override the defaults."""
    row: dict[str, Any] = {
        "name": "Asha Rao",
        "email": "asha@example.com",
        "city": "Pune",
        "tier": "silver",
        "customer_id": key,
        "source_lsn": lsn,
        "source_op": "u",
        "is_current": True,
        "is_deleted": False,
        "valid_from": at(9, 0),
        "valid_to": OPEN_END,
        "source_updated_at": None,
        "created_batch_id": BATCH,
        "closed_batch_id": None,
        "loaded_at": LOADED,
    }
    row.update(values)
    row["customer_sk"] = sk(key, lsn)
    row["row_hash"] = row_hash(row, TRACKED)
    assert set(row) == set(TABLES["dim_customer_scd2"].column_names)
    return row


def run(
    staged: list[dict[str, Any]],
    current: list[dict[str, Any]] | None = None,
    spec: DimSpec = CUSTOMERS,
) -> tuple[ChangeSet, ChangeCounters]:
    changes, counters = compute_scd2_changes(spec, staged, current or [], BATCH, LOADED)
    assert (changes.table, changes.key_column, changes.mode) == (
        spec.table,
        spec.sk_column,
        "upsert",
    )
    for row in changes.rows:
        assert set(row) == set(TABLES[spec.table].column_names)
    return changes, counters


def counted(
    applied: int = 0, stale: int = 0, no_change: int = 0, unknown: int = 0
) -> ChangeCounters:
    return ChangeCounters(applied, stale, no_change, unknown)


# ---- DESIGN §9.3, verbatim ----------------------------------------------------------------


def worked_example_events() -> list[dict[str, Any]]:
    mumbai = {"city": "Mumbai"}
    return [
        customer("c", 77, 2010, at(10, 1), 3, city="Delhi", tier="bronze"),
        customer("r", 42, 1000, at(8, 0, day=20, month=11), 14),
        customer("u", 42, 2000, at(10, 0), 15, **mumbai),
        customer("u", 42, 2050, at(10, 5), 16, **mumbai, tier="gold"),
        customer("u", 42, 2100, at(10, 7), 17, **mumbai, tier="gold"),
        customer("u", 42, 2050, at(10, 5), 18, **mumbai, tier="gold"),
        customer("u", 42, 2100, at(10, 7), 19, **mumbai, tier="gold"),
        customer("d", 42, 2200, at(10, 10), 20),
    ]


def before_state() -> list[dict[str, Any]]:
    return [
        version(
            42,
            1000,
            source_op="r",
            valid_from=EPOCH_START,
            source_updated_at=at(8, 0, day=20, month=11),
            created_batch_id=EARLIER,
        )
    ]


def after_state() -> list[dict[str, Any]]:
    mumbai = {"city": "Mumbai"}
    return [
        version(
            42,
            1000,
            source_op="r",
            valid_from=EPOCH_START,
            valid_to=at(10, 0),
            is_current=False,
            source_updated_at=at(8, 0, day=20, month=11),
            created_batch_id=EARLIER,
            closed_batch_id=BATCH,
        ),
        version(
            42,
            2000,
            **mumbai,
            valid_from=at(10, 0),
            valid_to=at(10, 5),
            is_current=False,
            source_updated_at=at(10, 0),
            closed_batch_id=BATCH,
        ),
        version(
            42,
            2050,
            **mumbai,
            tier="gold",
            valid_from=at(10, 5),
            valid_to=at(10, 10),
            is_current=False,
            source_updated_at=at(10, 5),
            closed_batch_id=BATCH,
        ),
        version(
            42,
            2200,
            **mumbai,
            tier="gold",
            source_op="d",
            valid_from=at(10, 10),
            is_deleted=True,
            source_updated_at=at(10, 5),
        ),
        version(
            77,
            2010,
            city="Delhi",
            tier="bronze",
            source_op="c",
            valid_from=at(10, 1),
            source_updated_at=at(10, 1),
        ),
    ]


def test_worked_example() -> None:
    changes, counters = run(worked_example_events(), before_state())
    expected = after_state()
    assert len(changes.rows) == 5  # 1 closed + 4 new
    for got, want in zip(changes.rows, expected, strict=True):
        assert got == want
    assert counters == counted(applied=4, stale=2, no_change=2, unknown=0)
    assert counters.noop == 4


def test_replaying_the_same_events_changes_nothing() -> None:
    events = worked_example_events()
    changes, counters = run(events, [after_state()[3], after_state()[4]])
    assert changes.rows == ()
    assert counters == counted(stale=len(events))


def test_a_batch_in_two_halves_gives_the_same_result() -> None:
    events = worked_example_events()
    state: dict[int, list[dict[str, Any]]] = {42: before_state()}
    for half in (events[:5], events[5:]):
        keys = {e["customer_id"] for e in half}
        now_current = [v for k in keys for v in state.get(k, []) if v["is_current"]]
        changes, _ = run(half, now_current)
        apply_changes_in_memory(state, changes, "customer_id")
    rows = sorted((v for vs in state.values() for v in vs), key=lambda v: v["customer_sk"])
    want = sorted(after_state(), key=lambda v: v["customer_sk"])
    ignore = {"created_batch_id", "closed_batch_id", "loaded_at"}
    strip = lambda rs: [{k: v for k, v in r.items() if k not in ignore} for r in rs]  # noqa: E731
    assert strip(rows) == strip(want)


# ---- other cases ----------------------------------------------------------------------------


def test_first_snapshot_version_is_valid_since_forever() -> None:
    changes, counters = run([customer("r", 5, 100, at(8, 0, day=20, month=11))])
    [row] = changes.rows
    assert (row["valid_from"], row["source_op"], row["is_current"]) == (EPOCH_START, "r", True)
    assert row["source_updated_at"] == at(8, 0, day=20, month=11)
    assert counters == counted(applied=1)


def test_first_create_starts_at_its_event_time() -> None:
    [row] = run([customer("c", 5, 100, at(9, 30))])[0].rows
    assert (row["valid_from"], row["valid_to"], row["created_batch_id"]) == (
        at(9, 30),
        OPEN_END,
        BATCH,
    )
    assert (row["closed_batch_id"], row["loaded_at"], row["is_deleted"]) == (None, LOADED, False)


def test_first_update_of_an_unseen_key_is_a_new_version() -> None:
    [row] = run([customer("u", 5, 100, at(9, 30))])[0].rows
    assert (row["valid_from"], row["source_op"]) == (at(9, 30), "u")


def test_touch_only_update_makes_no_version() -> None:
    current = [version(5, 100, valid_from=at(9, 0))]
    changes, counters = run([customer("u", 5, 200, at(9, 30), email="asha@example.com")], current)
    assert changes.rows == () and counters == counted(no_change=1)


def test_resnapshot_with_unchanged_values_is_no_change() -> None:
    current = [version(5, 100, source_op="r", valid_from=EPOCH_START)]
    changes, counters = run([customer("r", 5, 500, at(8, 0))], current)
    assert changes.rows == () and counters == counted(no_change=1)


def test_resnapshot_with_changed_values_makes_a_version() -> None:
    current = [version(5, 100, source_op="r", valid_from=EPOCH_START)]
    changes, counters = run([customer("r", 5, 500, at(8, 0, day=1), city="Delhi")], current)
    old, new = changes.rows
    assert (old["is_current"], old["valid_to"]) == (False, at(8, 0, day=1))  # not before 1970
    assert (new["valid_from"], new["city"], new["source_op"]) == (at(8, 0, day=1), "Delhi", "r")
    assert counters == counted(applied=1)


def test_clock_going_backwards_is_clamped() -> None:
    current = [version(5, 100, valid_from=at(12, 0))]
    changes, _ = run([customer("u", 5, 200, at(11, 0), city="Delhi")], current)
    old, new = changes.rows
    assert (
        old["valid_to"] == at(12, 0) == new["valid_from"]
    )  # a zero-length version, never negative


def test_delete_of_an_unknown_key() -> None:
    changes, counters = run([customer("d", 9, 100, at(9, 0))])
    assert changes.rows == () and counters == counted(unknown=1)
    assert counters.noop == 1


def test_delete_keeps_the_last_values() -> None:
    current = [version(5, 100, valid_from=at(9, 0), source_updated_at=at(9, 0))]
    changes, counters = run([customer("d", 5, 200, at(9, 30))], current)
    old, gone = changes.rows
    assert (old["is_current"], old["valid_to"]) == (False, at(9, 30))
    assert (gone["is_deleted"], gone["is_current"], gone["valid_from"]) == (True, True, at(9, 30))
    assert (gone["city"], gone["tier"], gone["row_hash"]) == (
        "Pune",
        "silver",
        current[0]["row_hash"],
    )
    assert (gone["source_lsn"], gone["source_op"], gone["source_updated_at"]) == (
        200,
        "d",
        at(9, 0),
    )
    assert counters == counted(applied=1)


def test_double_delete() -> None:
    current = [version(5, 100, valid_from=at(9, 0))]
    changes, counters = run(
        [customer("d", 5, 200, at(9, 30)), customer("d", 5, 300, at(9, 40), 1)], current
    )
    assert len(changes.rows) == 2  # still only the close and the deletion
    assert counters == counted(applied=1, no_change=1)
    again, more = run([customer("d", 5, 400, at(9, 50))], [changes.rows[1]])
    assert again.rows == () and more == counted(no_change=1)


def test_recreate_after_delete() -> None:
    gone = version(5, 200, valid_from=at(9, 30), is_deleted=True, source_op="d")
    changes, counters = run([customer("c", 5, 300, at(10, 0))], [gone])  # same values as before
    closed, live = changes.rows
    assert (closed["is_current"], closed["valid_to"], closed["is_deleted"]) == (
        False,
        at(10, 0),
        True,
    )
    assert (live["is_deleted"], live["is_current"], live["valid_from"]) == (False, True, at(10, 0))
    assert counters == counted(applied=1)


def test_a_stale_event_is_ignored_even_if_newer_looking() -> None:
    current = [version(5, 300, valid_from=at(9, 0))]
    changes, counters = run(
        [customer("u", 5, 300, at(9, 50), city="X"), customer("u", 5, 200, at(9, 55), 1, city="Y")],
        current,
    )
    assert changes.rows == () and counters == counted(stale=2)


def test_events_are_applied_in_lsn_order_whatever_their_order_in_the_batch() -> None:
    events = [
        customer("u", 5, 300, at(9, 30), 3, city="C"),
        customer("c", 5, 100, at(9, 0), 1, city="A"),
        customer("u", 5, 200, at(9, 10), 2, city="B"),
    ]
    changes, _ = run(events)
    assert [(r["city"], r["valid_to"]) for r in changes.rows] == [
        ("A", at(9, 10)),
        ("B", at(9, 30)),
        ("C", OPEN_END),
    ]


def test_two_keys_are_independent() -> None:
    current = [version(1, 100, valid_from=at(9, 0)), version(2, 100, valid_from=at(9, 0))]
    events = [
        customer("u", 2, 300, at(9, 30), city="Delhi"),
        customer("u", 1, 50, at(9, 31)),  # stale for key 1 only
        customer("d", 3, 400, at(9, 32)),
    ]
    changes, counters = run(events, current)
    assert sorted({r["customer_id"] for r in changes.rows}) == [2]
    assert counters == counted(applied=1, stale=1, unknown=1)


def test_product_prices_compare_by_value() -> None:
    def product(price: str) -> dict[str, Any]:
        row: dict[str, Any] = {"name": "Widget", "category": "books", "price": Decimal(price)}
        row["row_hash"] = row_hash(row, PRODUCTS.tracked_columns)
        key = surrogate_key("products", 1, 100)
        return {
            **dict.fromkeys(TABLES["dim_product_scd2"].column_names),
            **row,
            "product_id": 1,
            "product_sk": key,
            "valid_from": at(9, 0),
            "valid_to": OPEN_END,
            "is_current": True,
            "is_deleted": False,
            "source_lsn": 100,
            "source_op": "c",
        }

    same = make_stg_row("products", "u", 1, 200, at(9, 30), price=Decimal("20"))
    assert run([dict(same)], [product("20.00")], PRODUCTS)[1] == counted(no_change=1)
    dearer = make_stg_row("products", "u", 1, 200, at(9, 30), price=Decimal("20.01"))
    changes, counters = run([dict(dearer)], [product("20.00")], PRODUCTS)
    assert counters == counted(applied=1) and changes.rows[1]["price"] == Decimal("20.01")


def test_dim_spec_for(registry: ContractRegistry) -> None:
    assert dim_spec_for(registry.active("customers")) == CUSTOMERS
    assert dim_spec_for(registry.active("products")) == PRODUCTS
    with pytest.raises(ContractError):
        dim_spec_for(registry.active("orders"))


def test_apply_changes_in_memory() -> None:
    first = version(5, 100, valid_from=at(9, 0))
    state: dict[int, list[dict[str, Any]]] = {5: [first]}
    closed = {**first, "is_current": False, "valid_to": at(9, 30)}
    newer = version(5, 200, valid_from=at(9, 30), city="Delhi")
    other = version(6, 100, valid_from=at(9, 0))
    apply_changes_in_memory(
        state, ChangeSet("dim_customer_scd2", "customer_sk", (closed, newer, other)), "customer_id"
    )
    assert state == {5: [closed, newer], 6: [other]}
    assert state[5][0] is not closed  # copies, so later edits cannot leak


def test_lsn_decides_the_order_not_the_kafka_offset() -> None:
    events = [
        customer("u", 5, 200, at(9, 30), 5, city="B"),  # first in the topic, but the later change
        customer("c", 5, 100, at(9, 0), 9, city="A"),
    ]
    changes, counters = run(events)
    assert [(r["city"], r["source_lsn"]) for r in changes.rows] == [("A", 100), ("B", 200)]
    assert counters == counted(applied=2)


def test_same_lsn_falls_back_to_the_offset() -> None:
    first = customer("c", 5, 100, at(9, 0), 5, city="A")
    resent = customer("c", 5, 100, at(9, 0), 9, city="A")
    assert run([resent, first])[1] == counted(applied=1, stale=1)
