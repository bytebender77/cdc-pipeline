"""A rebuild from the raw events gives the same tables as five incremental batches."""

from __future__ import annotations

import pytest
from builders import make_batch
from scenario import (
    batch_one,
    batch_three,
    batch_two,
    dump,
    feed,
    message,
    target_tables,
    ts,
)

from cdc_pipeline.errors import BatchStateError
from cdc_pipeline.pipeline.steps import PipelineContext, run_batch
from cdc_pipeline.rebuild import rebuild_history
from cdc_pipeline.types import BatchStatus, ChangeCounters

S = BatchStatus


def batch_four(ctx: PipelineContext) -> None:
    """An order whose customer is not known yet, a re-sent event, and a price change."""
    feed(
        ctx,
        "orders",
        message("orders", "c", 6, 500, ts(11, 30), customer_id=9, product_id=2, quantity=3),
    )
    feed(  # order 4 again, exactly as before: Kafka delivered it twice
        ctx,
        "orders",
        message(
            "orders",
            "c",
            4,
            311,
            ts(10, 30),
            customer_id=1,
            product_id=2,
            quantity=4,
            status="paid",
        ),
    )
    feed(ctx, "products", message("products", "u", 2, 510, ts(11, 40), price="6.50"))


def batch_five(ctx: PipelineContext) -> None:
    """The late customer arrives (a snapshot read), a customer and an order are deleted."""
    feed(ctx, "customers", message("customers", "r", 9, 600, ts(11, 50), tier="bronze"))
    feed(ctx, "customers", message("customers", "d", 2, 601, ts(11, 55)))
    feed(ctx, "orders", message("orders", "u", 6, 602, ts(11, 58), status="paid", customer_id=9,
                                product_id=2, quantity=3))  # fmt: skip
    feed(ctx, "orders", message("orders", "d", 1, 603, ts(11, 59)))


@pytest.fixture
def five_batches(live_ctx: PipelineContext) -> PipelineContext:
    for step in (batch_one, batch_two, batch_three, batch_four, batch_five):
        step(live_ctx)
        assert run_batch(live_ctx).status is S.COMMITTED
    return live_ctx


def test_the_scenario_covers_what_a_rebuild_must_get_right(five_batches: PipelineContext) -> None:
    fact = {r["order_id"]: r for r in dump(five_batches, "fact_orders")}
    assert fact[1]["is_deleted"] and fact[3]["is_deleted"]  # deletes
    assert fact[6]["customer_sk"] is not None  # resolved only once its late customer arrived
    versions = [r for r in dump(five_batches, "dim_customer_scd2") if r["customer_id"] == 2]
    assert [(v["is_current"], v["is_deleted"]) for v in versions] == [(False, False), (True, True)]


def test_rebuild_equals_the_incremental_tables_on_every_column(
    five_batches: PipelineContext,
) -> None:
    before = target_tables(five_batches)
    counters = rebuild_history(five_batches)
    assert target_tables(five_batches) == before
    assert counters.applied > 0
    applied = sum(b.events_applied or 0 for b in five_batches.store.recent(10))
    assert counters.applied == applied  # it replayed exactly what the batches applied


def test_rebuild_repairs_a_damaged_warehouse(five_batches: PipelineContext) -> None:
    before = target_tables(five_batches)
    wh = five_batches.warehouse
    wh.execute("DELETE FROM {dim_customer_scd2} WHERE customer_id = 1")
    wh.execute("UPDATE {fact_orders} SET status = 'wrong', customer_sk = NULL")
    wh.execute("DELETE FROM {dim_product_scd2} WHERE TRUE")
    assert target_tables(five_batches) != before
    rebuild_history(five_batches)
    assert target_tables(five_batches) == before


def test_rebuild_removes_rows_the_history_does_not_explain(five_batches: PipelineContext) -> None:
    before = target_tables(five_batches)
    wh = five_batches.warehouse
    [fact] = wh.query("SELECT * FROM {fact_orders} WHERE order_id = 2")
    wh.insert_rows("fact_orders", [{**fact, "order_id": 999}])
    [version] = wh.query("SELECT * FROM {dim_customer_scd2} WHERE customer_id = 9")
    wh.insert_rows("dim_customer_scd2", [{**version, "customer_sk": 12345, "customer_id": 555}])
    assert target_tables(five_batches) != before
    rebuild_history(five_batches)
    assert target_tables(five_batches) == before


def test_rebuilding_twice_changes_nothing(five_batches: PipelineContext) -> None:
    rebuild_history(five_batches)
    once = target_tables(five_batches)
    assert rebuild_history(five_batches) == rebuild_history(five_batches)
    assert target_tables(five_batches) == once


@pytest.mark.parametrize("status", [S.STARTED, S.EXTRACTED, S.STAGED, S.AUDITED, S.PUBLISHED])
def test_rebuild_refuses_while_a_batch_is_in_flight(
    five_batches: PipelineContext, status: BatchStatus
) -> None:
    ctx = five_batches
    ctx.store.create(make_batch("b_20261209T130000_aaaaaa", status, ts(13)))
    before = target_tables(ctx)
    with pytest.raises(BatchStateError, match="in flight"):
        rebuild_history(ctx)
    assert target_tables(ctx) == before


def test_blocked_and_abandoned_batches_are_left_out(five_batches: PipelineContext) -> None:
    ctx = five_batches
    for batch_id, status in (
        ("b_20261209T130000_aaaaaa", S.BLOCKED),
        ("b_20261209T131000_bbbbbb", S.ABANDONED),
    ):
        ctx.store.create(make_batch(batch_id, status, ts(13)))
    before = target_tables(ctx)
    rebuild_history(ctx)
    assert target_tables(ctx) == before


def test_rebuild_with_no_committed_batch_does_nothing(live_ctx: PipelineContext) -> None:
    assert rebuild_history(live_ctx) == ChangeCounters()
    assert dump(live_ctx, "fact_orders") == []


def test_the_empty_batch_between_real_ones_does_not_matter(live_ctx: PipelineContext) -> None:
    batch_one(live_ctx)
    run_batch(live_ctx)
    assert run_batch(live_ctx).status is S.EMPTY
    batch_two(live_ctx)
    run_batch(live_ctx)
    before = target_tables(live_ctx)
    rebuild_history(live_ctx)
    assert target_tables(live_ctx) == before
