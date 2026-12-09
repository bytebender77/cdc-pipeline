from __future__ import annotations

from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest
from scenario import batch_one, batch_three, batch_two, dump, feed, message, ts

from cdc_pipeline.cli import main
from cdc_pipeline.marts import build_marts
from cdc_pipeline.pipeline.steps import PipelineContext, run_batch
from cdc_pipeline.warehouse.duckdb_adapter import DuckDBWarehouse

DAY = date(2026, 12, 9)


def rows(ctx: PipelineContext) -> dict[str, tuple[int, int, Decimal, int]]:
    return {
        r["customer_tier"]: (
            r["orders_count"],
            r["units_sold"],
            r["revenue"],
            r["orders_missing_price"],
        )
        for r in dump(ctx, "mart_revenue_by_tier_daily")
    }


def order(
    order_id: int, when: int, status: str, customer: int = 1, product: int = 1, qty: int = 1
) -> str:
    return message(
        "orders", "c", order_id, 500 + order_id, ts(when, 0),
        customer_id=customer, product_id=product, quantity=qty, status=status,
    )  # fmt: skip


def seed(ctx: PipelineContext) -> None:
    feed(ctx, "customers", message("customers", "c", 1, 100, ts(8, 0), tier="gold"))
    feed(ctx, "products", message("products", "c", 1, 110, ts(8, 0), price="10.00"))


def test_only_paid_and_shipped_orders_count(live_ctx: PipelineContext) -> None:
    ctx = live_ctx
    seed(ctx)
    for number, status in enumerate(["placed", "paid", "shipped", "cancelled"], start=1):
        feed(ctx, "orders", order(number, 9, status, qty=number))
    feed(ctx, "orders", order(5, 9, "paid", qty=5), message("orders", "d", 5, 600, ts(9, 30)))
    run_batch(ctx)
    assert rows(ctx) == {"gold": (2, 5, Decimal("50.00"), 0)}  # orders 2 and 3: 2 + 3 units


def test_an_unresolved_customer_is_tier_unknown(live_ctx: PipelineContext) -> None:
    ctx = live_ctx
    seed(ctx)
    feed(ctx, "orders", order(1, 9, "paid", customer=1), order(2, 9, "paid", customer=77))
    run_batch(ctx)
    assert rows(ctx) == {
        "gold": (1, 1, Decimal("10.00"), 0),
        "unknown": (1, 1, Decimal("10.00"), 0),
    }
    feed(ctx, "customers", message("customers", "c", 77, 120, ts(8, 30), tier="silver"))
    run_batch(ctx)  # the customer arrives: the mart is rebuilt with the right tier
    assert set(rows(ctx)) == {"gold", "silver"}


def test_a_later_customer_deletion_does_not_change_the_mart(live_ctx: PipelineContext) -> None:
    ctx = live_ctx
    seed(ctx)
    feed(ctx, "orders", order(1, 9, "paid", qty=2))
    run_batch(ctx)
    before = rows(ctx)
    feed(ctx, "customers", message("customers", "d", 1, 700, ts(11, 0)))
    run_batch(ctx)
    assert rows(ctx) == before == {"gold": (1, 2, Decimal("20.00"), 0)}


def test_orders_without_a_price_are_counted_but_add_no_revenue(live_ctx: PipelineContext) -> None:
    ctx = live_ctx
    seed(ctx)
    feed(ctx, "orders", order(1, 9, "paid", qty=2), order(2, 9, "paid", product=99, qty=3))
    run_batch(ctx)
    assert rows(ctx) == {"gold": (2, 5, Decimal("20.00"), 1)}


def test_the_mart_is_rebuilt_whole_and_idempotently(live_ctx: PipelineContext) -> None:
    ctx = live_ctx
    for step in (batch_one, batch_two, batch_three):
        step(ctx)
        run_batch(ctx)
    before = dump(ctx, "mart_revenue_by_tier_daily")
    assert [r["order_date"] for r in before] == [DAY, DAY]
    count = build_marts(ctx.warehouse, ctx.now_fn(), "b_20261209T130000_abcdef")
    after = dump(ctx, "mart_revenue_by_tier_daily")
    assert count == len(after) == 2
    assert [{k: v for k, v in r.items() if k not in ("built_at", "batch_id")} for r in after] == [
        {k: v for k, v in r.items() if k not in ("built_at", "batch_id")} for r in before
    ]
    assert {r["batch_id"] for r in after} == {"b_20261209T130000_abcdef"}


def test_cli_build_marts(
    live_ctx: PipelineContext,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ctx = live_ctx
    path = tmp_path / "w.duckdb"
    monkeypatch.setenv("DUCKDB_PATH", str(path))
    monkeypatch.setenv("WAREHOUSE_BACKEND", "duckdb")
    monkeypatch.setenv("CONTRACTS_DIR", str(Path(__file__).resolve().parents[2] / "contracts"))
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "")
    with DuckDBWarehouse(path) as warehouse:
        warehouse.create_tables()
    assert main(["build-marts"]) == 4  # nothing committed yet
    assert "no batch has been committed" in capsys.readouterr().err
    with DuckDBWarehouse(path) as warehouse:
        ctx.warehouse = warehouse
        seed(ctx)
        feed(ctx, "orders", order(1, 9, "paid"))
        batch_id = run_batch(ctx).batch_id
    assert main(["build-marts"]) == 0
    assert capsys.readouterr().out.strip() == "1"
    assert main(["build-marts", "--batch-id", batch_id]) == 0
    assert main(["build-marts", "--batch-id", "b_20200101T000000_000000"]) == 4
