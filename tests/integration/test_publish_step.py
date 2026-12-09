from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from builders import make_message
from scenario import dump, feed, target_tables, ts

from cdc_pipeline.cli import main
from cdc_pipeline.errors import BatchStateError, GateBlockedError
from cdc_pipeline.pipeline.steps import (
    PipelineContext,
    audit,
    commit_offsets,
    extract,
    publish,
    run_batch,
    start_batch,
    validate,
)
from cdc_pipeline.timeutil import EPOCH_START
from cdc_pipeline.transform.hashing import surrogate_key
from cdc_pipeline.types import BatchStatus, ChangeSet
from cdc_pipeline.warehouse.duckdb_adapter import DuckDBWarehouse

S = BatchStatus
FOREVER = datetime(9999, 12, 31, tzinfo=UTC)  # "still current"
CUSTOMER_COLUMNS = (
    "customer_sk",
    "customer_id",
    "city",
    "tier",
    "valid_from",
    "valid_to",
    "is_current",
    "is_deleted",
    "source_lsn",
    "source_op",
)


def sk(customer_id: int, lsn: int) -> int:
    return surrogate_key("customers", customer_id, lsn)


def customers_view(ctx: PipelineContext) -> list[dict[str, Any]]:
    return [{c: row[c] for c in CUSTOMER_COLUMNS} for row in dump(ctx, "dim_customer_scd2")]


def version(customer_id: int, lsn: int, **values: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "customer_sk": sk(customer_id, lsn),
        "customer_id": customer_id,
        "valid_to": FOREVER,
        "is_current": True,
        "is_deleted": False,
        "source_lsn": lsn,
    }
    return {**base, **values}


def first_batch(ctx: PipelineContext) -> None:
    """The initial snapshot of DESIGN §9.3: customer 42 and one product."""
    snapshot = ts(8, 0, day=20, month=11)
    feed(
        ctx,
        "customers",
        make_message("customers", "r", 42, 1000, snapshot, city="Pune"),
        partition=1,
    )
    feed(ctx, "products", make_message("products", "r", 1, 500, snapshot))
    assert run_batch(ctx).status is S.COMMITTED


def second_batch_events(ctx: PipelineContext) -> None:
    """Partition 1 of customers as in DESIGN §9.3, customer 77 on partition 0, and one order."""
    mumbai = {"city": "Mumbai"}
    feed(
        ctx,
        "customers",
        make_message("customers", "r", 42, 1000, ts(8, 0, day=20, month=11), city="Pune"),
        make_message("customers", "u", 42, 2000, ts(10, 0), **mumbai),
        make_message("customers", "u", 42, 2050, ts(10, 5), **mumbai, tier="gold"),
        make_message("customers", "u", 42, 2100, ts(10, 7), **mumbai, tier="gold"),
        make_message("customers", "u", 42, 2050, ts(10, 5), **mumbai, tier="gold"),
        make_message("customers", "u", 42, 2100, ts(10, 7), **mumbai, tier="gold"),
        make_message("customers", "d", 42, 2200, ts(10, 10)),
        partition=1,
    )
    feed(
        ctx,
        "customers",
        make_message("customers", "c", 77, 2010, ts(10, 1), city="Delhi", tier="bronze"),
    )
    feed(
        ctx,
        "orders",
        make_message(
            "orders",
            "c",
            9001,
            2060,
            ts(10, 6),
            customer_id=42,
            product_id=1,
            quantity=3,
            status="paid",
        ),
    )


def test_the_worked_example_end_to_end(live_ctx: PipelineContext) -> None:
    ctx = live_ctx
    first_batch(ctx)
    assert customers_view(ctx) == [
        version(42, 1000, city="Pune", tier="silver", valid_from=EPOCH_START, source_op="r")
    ]
    second_batch_events(ctx)
    batch = run_batch(ctx)

    assert batch.status is S.COMMITTED
    assert (batch.events_applied, batch.events_noop) == (
        4 + 1,
        4,
    )  # 4 customer versions + the order
    assert customers_view(ctx) == [
        version(42, 1000, city="Pune", tier="silver", valid_from=EPOCH_START,
                valid_to=ts(10, 0), is_current=False, source_op="r"),
        version(42, 2000, city="Mumbai", tier="silver", valid_from=ts(10, 0),
                valid_to=ts(10, 5), is_current=False, source_op="u"),
        version(42, 2050, city="Mumbai", tier="gold", valid_from=ts(10, 5),
                valid_to=ts(10, 10), is_current=False, source_op="u"),
        version(42, 2200, city="Mumbai", tier="gold", valid_from=ts(10, 10),
                is_deleted=True, source_op="d"),
        version(77, 2010, city="Delhi", tier="bronze", valid_from=ts(10, 1),
                source_op="c"),
    ]  # fmt: skip

    [order] = dump(ctx, "fact_orders")
    assert order["customer_sk"] == sk(42, 2050)  # the version valid when the order was placed
    assert order["product_sk"] == surrogate_key("products", 1, 500)
    assert (order["unit_price"], order["order_amount"]) == (Decimal("20.00"), Decimal("60.00"))
    assert order["order_placed_at"] == ts(10, 6)

    published = ctx.warehouse.query(
        "SELECT published_at FROM {batch_metadata} WHERE batch_id = @batch_id",
        {"batch_id": batch.batch_id},
    )
    assert published[0]["published_at"] is not None


def staged_and_audited(ctx: PipelineContext) -> str:
    batch_id = start_batch(ctx, "test").batch_id
    extract(ctx, batch_id)
    validate(ctx, batch_id)
    audit(ctx, batch_id)
    return batch_id


def test_publishing_twice_changes_nothing(live_ctx: PipelineContext) -> None:
    ctx = live_ctx
    first_batch(ctx)
    second_batch_events(ctx)
    batch_id = staged_and_audited(ctx)
    published = publish(ctx, batch_id)
    assert published.status is S.PUBLISHED
    before = target_tables(ctx)
    again = publish(ctx, batch_id)
    assert again == published
    assert target_tables(ctx) == before
    assert commit_offsets(ctx, batch_id).status is S.COMMITTED
    assert publish(ctx, batch_id).status is S.COMMITTED  # still a no-op once committed
    assert target_tables(ctx) == before


def test_publish_needs_an_audited_batch(ctx: PipelineContext) -> None:
    feed(ctx, "customers", make_message("customers", "c", 1, 100, ts(10, 5)))
    batch_id = start_batch(ctx, "test").batch_id
    with pytest.raises(BatchStateError):
        publish(ctx, batch_id)
    extract(ctx, batch_id)
    validate(ctx, batch_id)
    with pytest.raises(BatchStateError):
        publish(ctx, batch_id)


def break_the_dimension(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make the SCD2 step return two current rows for one customer."""
    from cdc_pipeline.pipeline import steps

    real = steps.compute_scd2_changes

    def broken(spec: Any, staged: Any, current: Any, batch_id: str, loaded_at: datetime) -> Any:
        changes, counters = real(spec, staged, current, batch_id, loaded_at)
        if spec.table != "dim_customer_scd2" or not changes.rows:
            return changes, counters
        twin = {**changes.rows[-1], "customer_sk": 1}  # a second current version
        return ChangeSet(changes.table, changes.key_column, [*changes.rows, twin]), counters

    monkeypatch.setattr(steps, "compute_scd2_changes", broken)


def test_a_broken_invariant_rolls_everything_back(
    live_ctx: PipelineContext, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    ctx = live_ctx
    first_batch(ctx)
    second_batch_events(ctx)
    batch_id = staged_and_audited(ctx)
    before = target_tables(ctx)
    break_the_dimension(monkeypatch)

    with pytest.raises(GateBlockedError) as error:
        publish(ctx, batch_id)
    assert {g.gate_id for g in error.value.failures} == {"P1", "P2"}
    batch = ctx.store.get(batch_id)
    assert batch.status is S.BLOCKED and batch.finished_at is not None
    assert "P1_customer" in (batch.error_message or "")
    assert target_tables(ctx) == before  # nothing of the batch is visible
    assert any(getattr(r, "severity", "") == "CRITICAL" for r in caplog.records)
    # and the offsets were not committed, so the next batch reads the same events again
    assert commit_offsets_refused(ctx, batch_id)


def commit_offsets_refused(ctx: PipelineContext, batch_id: str) -> bool:
    try:
        commit_offsets(ctx, batch_id)
    except BatchStateError:
        return True
    return False


def test_cli_exit_code_for_a_broken_invariant(
    live_ctx: PipelineContext,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ctx = live_ctx
    path = tmp_path / "w.duckdb"
    with DuckDBWarehouse(path) as warehouse:
        warehouse.create_tables()
        ctx.warehouse = warehouse
        first_batch(ctx)
        second_batch_events(ctx)
        batch_id = staged_and_audited(ctx)
        before = target_tables(ctx)
    monkeypatch.setenv("DUCKDB_PATH", str(path))
    monkeypatch.setenv("WAREHOUSE_BACKEND", "duckdb")
    monkeypatch.setenv("CONTRACTS_DIR", str(Path(__file__).resolve().parents[2] / "contracts"))
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "")
    break_the_dimension(monkeypatch)

    assert main(["batch", "publish", "--batch-id", batch_id]) == 3
    assert "blocked by gates" in capsys.readouterr().err
    with DuckDBWarehouse(path) as warehouse:
        ctx.warehouse = warehouse
        assert target_tables(ctx) == before
        assert ctx.store.get(batch_id).status is S.BLOCKED
