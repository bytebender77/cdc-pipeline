"""Helpers for tests that run whole batches. Import as `from scenario import ...`."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from builders import make_message
from fakes import FakeEventSource

from cdc_pipeline.pipeline.steps import PipelineContext
from cdc_pipeline.warehouse.schema import TABLES

ORDER_BY = {
    "dim_customer_scd2": "customer_id, valid_from, source_lsn",
    "dim_product_scd2": "product_id, valid_from, source_lsn",
    "fact_orders": "order_id",
    "mart_revenue_by_tier_daily": "order_date, customer_tier",
}


def ts(hour: int, minute: int = 0, day: int = 9, month: int = 12) -> datetime:
    return datetime(2026, month, day, hour, minute, tzinfo=UTC)


def feed(ctx: PipelineContext, entity: str, *messages: str | None, partition: int = 0) -> None:
    """Put messages on the fake Kafka, as Debezium would."""
    assert isinstance(ctx.source, FakeEventSource)
    ctx.source.append(f"cdc.public.{entity}", partition, *messages)


def dump(ctx: PipelineContext, table: str) -> list[dict[str, Any]]:
    assert table in TABLES
    order = ORDER_BY.get(table, "1")
    return ctx.warehouse.query(f"SELECT * FROM {{{table}}} ORDER BY {order}")


def target_tables(ctx: PipelineContext) -> dict[str, list[dict[str, Any]]]:
    """Everything the pipeline publishes, in a comparable form.

    The mart's `built_at` and `batch_id` say when it was rebuilt, not what it holds.
    """
    tables = {name: dump(ctx, name) for name in ORDER_BY}
    tables["mart_revenue_by_tier_daily"] = [
        {k: v for k, v in row.items() if k not in ("built_at", "batch_id")}
        for row in tables["mart_revenue_by_tier_daily"]
    ]
    return tables


def message(entity: str, op: str, key: int, lsn: int, when: datetime, **values: Any) -> str:
    return make_message(entity, op, key, lsn, when, **values)


def batch_one(ctx: PipelineContext) -> None:
    """Two customers, two products, three orders (two of them still only `placed`)."""
    feed(ctx, "customers", message("customers", "c", 1, 100, ts(8, 30), tier="silver"))
    feed(ctx, "customers", message("customers", "c", 2, 101, ts(8, 30), tier="gold"))
    feed(ctx, "products", message("products", "c", 1, 110, ts(8, 0), price="20.00"))
    feed(ctx, "products", message("products", "c", 2, 111, ts(8, 0), price="5.00"))
    feed(
        ctx,
        "orders",
        message("orders", "c", 1, 120, ts(9, 0), customer_id=1, product_id=1, quantity=2),
    )
    feed(
        ctx,
        "orders",
        message(
            "orders",
            "c",
            2,
            121,
            ts(9, 30),
            customer_id=2,
            product_id=2,
            quantity=1,
            status="shipped",
        ),
    )
    feed(
        ctx,
        "orders",
        message("orders", "c", 3, 122, ts(9, 45), customer_id=2, product_id=1, quantity=1),
    )


def batch_two(ctx: PipelineContext) -> None:
    """Customer 1 becomes gold, product 1 gets dearer, order 1 is paid, order 4 arrives."""
    feed(ctx, "customers", message("customers", "u", 1, 300, ts(10, 0), tier="gold"))
    feed(ctx, "products", message("products", "u", 1, 305, ts(10, 20), price="25.00"))
    feed(
        ctx,
        "orders",
        message(
            "orders",
            "u",
            1,
            310,
            ts(10, 25),
            customer_id=1,
            product_id=1,
            quantity=2,
            status="paid",
        ),
    )
    feed(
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


def batch_three(ctx: PipelineContext) -> None:
    """Order 5 at the new price and tier; order 3 is deleted."""
    feed(
        ctx,
        "orders",
        message(
            "orders", "c", 5, 400, ts(11, 0), customer_id=1, product_id=1, quantity=1, status="paid"
        ),
    )
    feed(ctx, "orders", message("orders", "d", 3, 401, ts(11, 5)))
