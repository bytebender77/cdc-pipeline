from __future__ import annotations

from typing import Any

import pytest
from fakes import FakeEventSource
from scenario import batch_one, dump, feed, message, target_tables, ts

from cdc_pipeline.errors import KafkaIOError, WarehouseError
from cdc_pipeline.pipeline.steps import PipelineContext, run_batch
from cdc_pipeline.transform.hashing import surrogate_key
from cdc_pipeline.types import BatchStatus

S = BatchStatus


def statuses(ctx: PipelineContext) -> list[str]:
    rows = ctx.warehouse.query("SELECT status FROM {batch_metadata} ORDER BY started_at")
    return [row["status"] for row in rows]


def duplicates(ctx: PipelineContext) -> list[dict[str, Any]]:
    """Kafka positions read twice into one table, and surrogate keys that appear twice."""
    positions = ctx.warehouse.query(
        "SELECT kafka_topic, kafka_partition, kafka_offset FROM {stg_customers} "
        "GROUP BY 1, 2, 3 HAVING COUNT(*) > 1"
    )
    keys = ctx.warehouse.query(
        "SELECT customer_sk FROM {dim_customer_scd2} GROUP BY 1 HAVING COUNT(*) > 1"
    )
    return [*positions, *keys]


def test_a_failed_commit_is_finished_by_the_next_run(live_ctx: PipelineContext) -> None:
    ctx = live_ctx
    assert isinstance(ctx.source, FakeEventSource)
    batch_one(ctx)
    ctx.source.fail_on = {"commit"}
    with pytest.raises(KafkaIOError):
        run_batch(ctx)
    assert statuses(ctx) == ["PUBLISHED"]  # the data is visible, the offsets are not committed
    assert len(dump(ctx, "dim_customer_scd2")) == 2
    assert ctx.source.committed == {}
    published = target_tables(ctx)

    ctx.source.fail_on = set()
    feed(ctx, "customers", message("customers", "u", 1, 300, ts(10, 0), tier="gold"))
    second = run_batch(ctx)

    assert statuses(ctx) == ["COMMITTED", "COMMITTED"]
    assert second.events_total == 1  # only the new event: the first batch's offsets were committed
    assert ctx.source.committed  # by recovery
    assert duplicates(ctx) == []
    after = target_tables(ctx)
    assert (
        after["dim_customer_scd2"][:2] != published["dim_customer_scd2"][:2]
    )  # customer 1 moved on
    assert after["fact_orders"] == published["fact_orders"]


def test_a_failure_in_validate_is_abandoned_and_redone(
    live_ctx: PipelineContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    ctx = live_ctx
    batch_one(ctx)

    real = ctx.warehouse.replace_batch_rows

    def fail_in_validate(table: str, *args: Any) -> int:
        if table == "raw_cdc_events":  # extract's write goes through
            return real(table, *args)
        raise WarehouseError("injected")

    with monkeypatch.context() as patch:
        patch.setattr(ctx.warehouse, "replace_batch_rows", fail_in_validate)
        with pytest.raises(WarehouseError):
            run_batch(ctx)
    assert statuses(ctx) == ["EXTRACTED"]
    assert all(not rows for rows in target_tables(ctx).values())

    redone = run_batch(ctx)
    assert statuses(ctx) == ["ABANDONED", "COMMITTED"]
    assert redone.events_total == 7  # the same offsets again
    assert len(dump(ctx, "dim_customer_scd2")) == 2
    assert duplicates(ctx) == []


def test_a_late_customer_fixes_the_orders_key(live_ctx: PipelineContext) -> None:
    ctx = live_ctx
    feed(ctx, "products", message("products", "c", 1, 110, ts(8, 0), price="20.00"))
    feed(
        ctx,
        "orders",
        message("orders", "c", 1, 120, ts(9, 30), customer_id=5, product_id=1, quantity=2),
    )
    run_batch(ctx)
    [order] = dump(ctx, "fact_orders")
    assert order["customer_sk"] is None and order["product_sk"] is not None

    feed(ctx, "customers", message("customers", "c", 5, 100, ts(9, 0)))  # created before the order
    run_batch(ctx)
    [order] = dump(ctx, "fact_orders")
    assert order["customer_sk"] == surrogate_key("customers", 5, 100)
    assert order["order_amount"] == 40


def test_a_dimension_change_that_arrives_late_repoints_the_fact(live_ctx: PipelineContext) -> None:
    ctx = live_ctx
    feed(ctx, "customers", message("customers", "c", 1, 100, ts(8, 0), tier="silver"))
    feed(ctx, "products", message("products", "c", 1, 110, ts(8, 0), price="20.00"))
    feed(
        ctx,
        "orders",
        message("orders", "c", 1, 200, ts(10, 30), customer_id=1, product_id=1, quantity=1),
    )
    run_batch(ctx)
    assert dump(ctx, "fact_orders")[0]["customer_sk"] == surrogate_key("customers", 1, 100)

    # the upgrade happened at 10:00, before the order, but only reaches the warehouse now
    feed(ctx, "customers", message("customers", "u", 1, 300, ts(10, 0), tier="gold"))
    run_batch(ctx)
    assert dump(ctx, "fact_orders")[0]["customer_sk"] == surrogate_key("customers", 1, 300)
    versions = dump(ctx, "dim_customer_scd2")
    assert [(v["tier"], v["valid_from"], v["valid_to"]) for v in versions] == [
        ("silver", versions[0]["valid_from"], ts(10, 0)),
        ("gold", ts(10, 0), versions[1]["valid_to"]),
    ]
