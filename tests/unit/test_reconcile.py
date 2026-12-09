"""Reconciliation: the pure comparison, then the whole thing on a warehouse and a fake source."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pytest
from fakes import FakeSourceDb
from scenario import batch_one, batch_two, feed, message, ts

from cdc_pipeline.pipeline.steps import PipelineContext, run_batch
from cdc_pipeline.reconcile import ReconcileResult, compare_rows, reconcile_entity
from cdc_pipeline.types import ENTITIES, Entity

COLUMNS = ("name", "tier")


def row(name: str = "Asha", tier: str = "silver", **extra: Any) -> dict[str, Any]:
    return {"name": name, "tier": tier, **extra}


def test_identical_rows_are_ok() -> None:
    rows = {1: row(), 2: row("Ben", "gold")}
    result = compare_rows("customers", rows, dict(rows), set(), COLUMNS)
    assert result.ok and (result.source_rows, result.warehouse_rows) == (2, 2)
    assert result.excluded_pending_quarantine == 0


def test_missing_extra_and_mismatched_keys() -> None:
    source = {1: row(), 2: row("Ben"), 3: row("Cy", "gold")}
    warehouse = {1: row(), 3: row("Cy", "bronze"), 4: row("Di")}
    result = compare_rows("customers", source, warehouse, set(), COLUMNS)
    assert (result.missing_in_warehouse, result.extra_in_warehouse, result.mismatched) == (
        (2,),
        (4,),
        (3,),
    )
    assert not result.ok


@pytest.mark.parametrize(
    "bad",
    [
        ("missing_in_warehouse", {1: row()}, {}),
        ("extra_in_warehouse", {}, {1: row()}),
        ("mismatched", {1: row()}, {1: row(tier="gold")}),
    ],
)
def test_each_kind_of_difference_alone_makes_it_not_ok(bad: tuple[str, Any, Any]) -> None:
    field, source, warehouse = bad
    result = compare_rows("customers", source, warehouse, set(), COLUMNS)
    assert not result.ok and getattr(result, field) == (1,)


def test_only_the_listed_columns_are_compared() -> None:
    source = {1: row(updated_at=1, loaded_at="x")}
    warehouse = {1: row(updated_at=2, loaded_at="y")}
    assert compare_rows("customers", source, warehouse, set(), COLUMNS).ok


def test_prices_compare_by_value_not_by_scale() -> None:
    source = {1: {"price": Decimal("20.0")}}
    warehouse = {1: {"price": Decimal("20.00")}}
    assert compare_rows("products", source, warehouse, set(), ("price",)).ok


def test_pending_quarantine_keys_are_skipped_and_counted() -> None:
    source = {1: row(), 2: row("Ben"), 3: row("Cy")}
    warehouse = {1: row(), 2: row("Other"), 4: row("Di")}
    # 2 would mismatch, 3 is missing, 4 is extra, and all three wait for a quarantined fix
    result = compare_rows("customers", source, warehouse, {2, 3, 4, 99}, COLUMNS)
    assert result.ok
    assert result.excluded_pending_quarantine == 3  # 99 is in neither side: nothing was skipped
    unpending = compare_rows("customers", source, warehouse, {2}, COLUMNS)
    assert unpending.missing_in_warehouse == (3,) and unpending.excluded_pending_quarantine == 1


def test_only_the_first_20_keys_are_listed_but_the_result_is_still_not_ok() -> None:
    source = {key: row() for key in range(50, 0, -1)}
    result = compare_rows("customers", source, {}, set(), COLUMNS)
    assert result.missing_in_warehouse == tuple(range(1, 21))
    assert not result.ok and result.source_rows == 50


def test_result_to_dict() -> None:
    result = ReconcileResult("orders", 2, 1, (5,), (), (7,), 3)
    assert result.to_dict() == {
        "entity": "orders", "ok": False, "source_rows": 2, "warehouse_rows": 1,
        "missing_in_warehouse": [5], "extra_in_warehouse": [], "mismatched": [7],
        "excluded_pending_quarantine": 3,
    }  # fmt: skip


# reconcile_entity ---------------------------------------------------------------------------


def source_after_batch_one() -> dict[Entity, FakeSourceDb]:
    # key first, then the contract's tracked columns (customers: name, email, city, tier)
    customers = [(1, "Asha Rao", "asha@example.com", "Pune", "silver"),
                 (2, "Asha Rao", "asha@example.com", "Pune", "gold")]  # fmt: skip
    products = [(1, "Widget", "books", Decimal("20.00")), (2, "Widget", "books", Decimal("5.00"))]
    orders = [(1, 1, 1, 2, "placed"), (2, 2, 2, 1, "shipped"), (3, 2, 1, 1, "placed")]
    return {
        "customers": FakeSourceDb(customers),
        "products": FakeSourceDb(products),
        "orders": FakeSourceDb(orders),
    }


@pytest.fixture
def loaded(live_ctx: PipelineContext) -> PipelineContext:
    batch_one(live_ctx)
    run_batch(live_ctx)
    return live_ctx


def results(ctx: PipelineContext, sources: dict[Entity, FakeSourceDb]) -> dict[Entity, Any]:
    return {
        e: reconcile_entity(sources[e], ctx.warehouse, ctx.registry, e)  # type: ignore[arg-type]
        for e in ENTITIES
    }


def test_a_warehouse_that_matches_the_source_is_ok(loaded: PipelineContext) -> None:
    found = results(loaded, source_after_batch_one())
    assert all(r.ok for r in found.values())
    assert [found[e].source_rows for e in ENTITIES] == [2, 2, 3]
    assert [found[e].warehouse_rows for e in ENTITIES] == [2, 2, 3]


def test_the_source_query_names_the_contract_table_and_columns(loaded: PipelineContext) -> None:
    sources = source_after_batch_one()
    results(loaded, sources)
    from psycopg import sql

    query = sources["customers"].queries[0]
    assert isinstance(query, sql.Composable)
    text = query.as_string()
    assert text == (
        'SELECT "customer_id", "name", "email", "city", "tier" FROM "public"."customers"'
    )


def test_differences_are_found_per_entity(loaded: PipelineContext) -> None:
    sources = source_after_batch_one()
    sources["customers"].rows[0] = (1, "Asha Rao", "asha@example.com", "Pune", "gold")  # tier
    sources["orders"].rows.append((9, 1, 1, 1, "placed"))  # not in the warehouse
    sources["products"].rows.pop()  # only in the warehouse
    found = results(loaded, sources)
    assert found["customers"].mismatched == (1,)
    assert found["orders"].missing_in_warehouse == (9,)
    assert found["products"].extra_in_warehouse == (2,)
    assert not any(r.ok for r in found.values())


def test_a_deleted_row_is_gone_on_both_sides(live_ctx: PipelineContext) -> None:
    batch_one(live_ctx)
    feed(live_ctx, "orders", message("orders", "d", 3, 200, ts(10, 0)))
    run_batch(live_ctx)
    sources = source_after_batch_one()
    sources["orders"].rows.pop()  # the source deleted order 3 too
    assert results(live_ctx, sources)["orders"].ok
    still_there = results(live_ctx, source_after_batch_one())["orders"]
    assert still_there.missing_in_warehouse == (3,)  # the source says it exists, we say deleted


def quarantine(ctx: PipelineContext, entity: str, key: object, lsn: int | None) -> None:
    ctx.warehouse.insert_rows(
        "quarantine_events",
        [
            {
                "batch_id": "b_20261209T101500_3fa9c2", "kafka_topic": f"cdc.public.{entity}",
                "kafka_partition": 0, "kafka_offset": lsn or 0, "entity": entity,
                "source_op": "u", "primary_key_value": None if key is None else str(key),
                "source_lsn": lsn, "contract_version": 1, "violation_rules": "NOT_NULL",
                "violations": "[]", "message_value": None,
                "quarantined_at": datetime(2026, 12, 9, 12, 0, tzinfo=UTC),
            }
        ],
    )  # fmt: skip


def test_a_newer_quarantined_event_excuses_the_difference(loaded: PipelineContext) -> None:
    sources = source_after_batch_one()
    sources["customers"].rows[0] = (1, "Asha Rao", "asha@example.com", "Pune", "gold")
    assert results(loaded, sources)["customers"].mismatched == (1,)
    quarantine(loaded, "customers", 1, 5000)  # newer than the version the warehouse holds (100)
    fixed = results(loaded, sources)["customers"]
    assert fixed.ok and fixed.excluded_pending_quarantine == 1


def test_an_older_or_unrelated_quarantined_event_excuses_nothing(loaded: PipelineContext) -> None:
    sources = source_after_batch_one()
    sources["customers"].rows[0] = (1, "Asha Rao", "asha@example.com", "Pune", "gold")
    quarantine(loaded, "customers", 1, 50)  # older than the warehouse version: it was superseded
    quarantine(loaded, "customers", 1, 100)  # the very event the warehouse already applied
    quarantine(loaded, "orders", 1, 9999)  # another entity
    quarantine(loaded, "customers", None, 9999)  # unparsable event: no key
    quarantine(loaded, "customers", "abc", 9999)  # key is not a number
    quarantine(loaded, "customers", 2, None)  # no LSN
    found = results(loaded, sources)["customers"]
    assert found.mismatched == (1,) and found.excluded_pending_quarantine == 0


def test_a_quarantined_insert_that_never_reached_the_warehouse_is_pending(
    loaded: PipelineContext,
) -> None:
    sources = source_after_batch_one()
    sources["customers"].rows.append((7, "Bad", "bad", "Pune", "silver"))
    assert results(loaded, sources)["customers"].missing_in_warehouse == (7,)
    quarantine(loaded, "customers", 7, 800)
    assert results(loaded, sources)["customers"].ok


def test_only_the_current_version_of_a_dimension_row_counts(loaded: PipelineContext) -> None:
    batch_two(loaded)  # customer 1 silver -> gold, product 1 20.00 -> 25.00
    run_batch(loaded)
    sources = source_after_batch_one()
    sources["customers"].rows[0] = (1, "Asha Rao", "asha@example.com", "Pune", "gold")
    sources["products"].rows[0] = (1, "Widget", "books", Decimal("25.00"))
    sources["orders"].rows[0] = (1, 1, 1, 2, "paid")
    sources["orders"].rows.append((4, 1, 2, 4, "paid"))
    found = results(loaded, sources)
    assert all(r.ok for r in found.values()), [r.to_dict() for r in found.values()]
    assert found["customers"].warehouse_rows == 2  # three versions, two customers


def test_a_history_row_stored_after_the_current_one_is_ignored(loaded: PipelineContext) -> None:
    # Row order in a warehouse is not guaranteed (BigQuery has none), so the filter must do it.
    [current] = loaded.warehouse.query("SELECT * FROM {dim_customer_scd2} WHERE customer_id = 1")
    old = {**current, "customer_sk": 7, "tier": "bronze", "is_current": False}
    loaded.warehouse.insert_rows("dim_customer_scd2", [old])
    assert results(loaded, source_after_batch_one())["customers"].ok
