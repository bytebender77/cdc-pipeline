from __future__ import annotations

from datetime import date
from decimal import Decimal

from fakes import FakeEventSource
from scenario import batch_one, batch_three, batch_two, dump, feed, message, target_tables, ts

from cdc_pipeline.pipeline.steps import PipelineContext, run_batch
from cdc_pipeline.transform.hashing import surrogate_key
from cdc_pipeline.types import BatchStatus

S = BatchStatus
DAY = date(2026, 12, 9)


def mart(ctx: PipelineContext) -> dict[str, tuple[int, int, Decimal, int]]:
    return {
        row["customer_tier"]: (
            row["orders_count"],
            row["units_sold"],
            row["revenue"],
            row["orders_missing_price"],
        )
        for row in dump(ctx, "mart_revenue_by_tier_daily")
        if row["order_date"] == DAY
    }


def orders(ctx: PipelineContext) -> dict[int, dict[str, object]]:
    return {row["order_id"]: row for row in dump(ctx, "fact_orders")}


def test_three_batches_give_the_expected_tables(live_ctx: PipelineContext) -> None:
    ctx = live_ctx
    batch_one(ctx)
    assert run_batch(ctx).status is S.COMMITTED
    assert len(dump(ctx, "dim_customer_scd2")) == 2
    assert mart(ctx) == {"gold": (1, 1, Decimal("5.00"), 0)}  # only order 2 is paid or shipped

    batch_two(ctx)
    assert run_batch(ctx).status is S.COMMITTED
    customer_one = [r for r in dump(ctx, "dim_customer_scd2") if r["customer_id"] == 1]
    assert [(r["tier"], r["is_current"]) for r in customer_one] == [
        ("silver", False),
        ("gold", True),
    ]
    assert mart(ctx) == {
        "silver": (1, 2, Decimal("40.00"), 0),  # order 1 was placed while customer 1 was silver
        "gold": (2, 5, Decimal("25.00"), 0),
    }

    batch_three(ctx)
    assert run_batch(ctx).status is S.COMMITTED
    assert mart(ctx) == {
        "silver": (1, 2, Decimal("40.00"), 0),
        "gold": (3, 6, Decimal("50.00"), 0),  # order 5 is at the new price, 25.00
    }
    fact = orders(ctx)
    assert fact[1]["unit_price"] == Decimal("20.00")  # the price when it was placed, not today's
    assert fact[1]["customer_sk"] == surrogate_key("customers", 1, 100)
    assert fact[5]["unit_price"] == Decimal("25.00")
    assert fact[5]["customer_sk"] == surrogate_key("customers", 1, 300)
    assert fact[3]["is_deleted"] is True


def test_the_same_events_again_change_nothing(live_ctx: PipelineContext) -> None:
    ctx = live_ctx
    for step in (batch_one, batch_two, batch_three):
        step(ctx)
        assert run_batch(ctx).status is S.COMMITTED
    before = target_tables(ctx)
    assert isinstance(ctx.source, FakeEventSource)
    ctx.source.committed.clear()  # Kafka forgets what was read: everything arrives a second time

    replay = run_batch(ctx)
    assert replay.status is S.COMMITTED
    assert replay.events_total == 13
    assert replay.events_applied == 0
    assert target_tables(ctx) == before


def test_an_empty_batch_writes_nothing(live_ctx: PipelineContext) -> None:
    ctx = live_ctx
    empty = run_batch(ctx)
    assert empty.status is S.EMPTY and empty.finished_at is not None
    assert all(not rows for rows in target_tables(ctx).values())

    batch_one(ctx)
    run_batch(ctx)
    before = target_tables(ctx)
    again = run_batch(ctx)  # everything has been read
    assert again.status is S.EMPTY
    assert target_tables(ctx) == before
    assert ctx.warehouse.query(
        "SELECT COUNT(*) AS n FROM {raw_cdc_events} WHERE batch_id = @b", {"b": again.batch_id}
    ) == [{"n": 0}]


def test_batches_are_recorded(live_ctx: PipelineContext) -> None:
    ctx = live_ctx
    batch_one(ctx)
    first = run_batch(ctx)
    feed(ctx, "customers", message("customers", "u", 1, 300, ts(10, 0), tier="gold"))
    second = run_batch(ctx)
    assert (first.events_total, second.events_total) == (7, 1)
    assert second.committed_at is not None and second.published_at is not None
    assert set(second.step_durations_ms) >= {
        "start_batch",
        "extract",
        "validate",
        "audit",
        "publish",
        "commit_offsets",
        "build_marts",
    }
