from __future__ import annotations

import logging
from dataclasses import replace
from datetime import timedelta

import pytest
from builders import make_message
from scenario import feed, ts

from cdc_pipeline.errors import BatchStateError, GateBlockedError
from cdc_pipeline.pipeline.steps import PipelineContext, audit, extract, start_batch, validate
from cdc_pipeline.types import BatchRecord, BatchStatus, GateResult

S = BatchStatus


def staged_batch(ctx: PipelineContext) -> str:
    batch_id = start_batch(ctx, "test").batch_id
    extract(ctx, batch_id)
    validate(ctx, batch_id)
    return batch_id


def clean_feed(ctx: PipelineContext) -> None:
    feed(ctx, "customers", *(make_message("customers", "c", k, 100 + k, ts(10, 5)) for k in (1, 2)))
    feed(ctx, "products", make_message("products", "c", 1, 110, ts(10, 5)))
    feed(ctx, "orders", make_message("orders", "c", 1, 120, ts(10, 6)))


def gate(batch: BatchRecord, gate_id: str) -> GateResult:
    [found] = [g for g in batch.gate_results if g.gate_id == gate_id]
    return found


def alerts(caplog: pytest.LogCaptureFixture) -> list[tuple[str, str]]:
    return [(r.code, r.severity) for r in caplog.records if getattr(r, "alert", False)]


def test_a_clean_batch_is_audited(ctx: PipelineContext) -> None:
    clean_feed(ctx)
    batch = audit(ctx, staged_batch(ctx))
    assert batch.status is S.AUDITED
    assert [g.gate_id for g in batch.gate_results if g.gate_id.startswith("G1")] == [
        "G11",
        "G12",
        "G13",
        "G10",
        "G14",
    ]
    assert all(g.passed for g in batch.gate_results)
    assert gate(batch, "G14").observed == pytest.approx(9.0)  # minutes since the newest change
    assert {"validate", "audit"} <= set(batch.step_durations_ms)
    assert batch.error_message is None


def test_audit_again_does_not_repeat_its_gates(ctx: PipelineContext) -> None:
    clean_feed(ctx)
    batch_id = staged_batch(ctx)
    first = audit(ctx, batch_id)
    second = audit(ctx, batch_id)
    assert [g.gate_id for g in second.gate_results] == [g.gate_id for g in first.gate_results]
    assert len(second.gate_results) == 13  # G2, G3, 3 x (G8, G9), then G10 to G14 once


def test_a_missing_staging_row_is_caught(
    ctx: PipelineContext, caplog: pytest.LogCaptureFixture
) -> None:
    clean_feed(ctx)
    batch_id = staged_batch(ctx)
    ctx.warehouse.execute(
        "DELETE FROM {stg_customers} WHERE batch_id = @batch_id AND customer_id = 1",
        {"batch_id": batch_id},
    )
    with caplog.at_level(logging.INFO), pytest.raises(GateBlockedError) as error:
        audit(ctx, batch_id)
    assert [g.gate_id for g in error.value.failures] == ["G11"]
    batch = ctx.store.get(batch_id)
    assert batch.status is S.BLOCKED and batch.finished_at is not None
    assert "staging has 3 rows, the batch recorded 4" in gate(batch, "G11").message
    assert ("G11_RECONCILIATION", "CRITICAL") in alerts(caplog)


def test_a_duplicated_staging_row_is_caught(ctx: PipelineContext) -> None:
    clean_feed(ctx)
    batch_id = staged_batch(ctx)
    [row] = ctx.warehouse.query(
        "SELECT * FROM {stg_orders} WHERE batch_id = @batch_id", {"batch_id": batch_id}
    )
    ctx.warehouse.insert_rows("stg_orders", [row])
    with pytest.raises(GateBlockedError) as error:
        audit(ctx, batch_id)
    assert {g.gate_id for g in error.value.failures} == {"G11", "G12"}
    assert gate(ctx.store.get(batch_id), "G12").observed == 1.0


def test_numbers_that_do_not_add_up_are_caught(ctx: PipelineContext) -> None:
    clean_feed(ctx)
    batch_id = staged_batch(ctx)
    ctx.store.update(batch_id, now=ctx.now_fn(), events_skipped=3)
    with pytest.raises(GateBlockedError) as error:
        audit(ctx, batch_id)
    assert "does not add up" in error.value.failures[0].message


def test_an_orphan_order_only_raises_an_alert(
    ctx: PipelineContext, caplog: pytest.LogCaptureFixture
) -> None:
    feed(ctx, "orders", make_message("orders", "c", 1, 120, ts(10, 6), customer_id=99))
    with caplog.at_level(logging.INFO):
        batch = audit(ctx, staged_batch(ctx))
    assert batch.status is S.AUDITED
    orphan = gate(batch, "G13")
    assert (orphan.passed, orphan.action, orphan.observed) == (False, "ALERT", 1.0)
    assert alerts(caplog) == [("G13_ORPHAN_ORDERS", "WARNING")]


def test_a_customer_arriving_in_the_same_batch_is_not_an_orphan(ctx: PipelineContext) -> None:
    feed(ctx, "customers", make_message("customers", "c", 99, 100, ts(10, 5)))
    feed(ctx, "products", make_message("products", "c", 1, 110, ts(10, 5)))
    feed(ctx, "orders", make_message("orders", "c", 1, 120, ts(10, 6), customer_id=99))
    assert gate(audit(ctx, staged_batch(ctx)), "G13").passed


def test_a_volume_spike_needs_history_and_then_alerts(
    ctx: PipelineContext, caplog: pytest.LogCaptureFixture
) -> None:
    feed(
        ctx,
        "customers",
        *(make_message("customers", "c", k, 100 + k, ts(10, 5)) for k in range(120)),
    )
    batch_id = staged_batch(ctx)
    assert gate(audit(ctx, batch_id), "G10").message == "not enough history"

    for number in range(5):  # five committed batches of 10 events: the limit becomes 100
        done = replace(
            ctx.store.get(batch_id),
            batch_id=f"b_20261208T1{number}0000_aaaaaa",
            status=S.COMMITTED,
            started_at=ts(10, 0, day=8) + timedelta(hours=number),
            events_total=10,
        )
        ctx.store.create(done)
    with caplog.at_level(logging.INFO):
        batch = audit(ctx, batch_id)
    spike = gate(batch, "G10")
    assert (spike.passed, spike.action, spike.observed, spike.threshold) == (
        False,
        "ALERT",
        120,
        100,
    )
    assert batch.status is S.AUDITED
    assert alerts(caplog) == [("G10_VOLUME_SPIKE", "WARNING")]


def test_old_changes_raise_a_freshness_alert(
    ctx: PipelineContext, caplog: pytest.LogCaptureFixture
) -> None:
    feed(ctx, "customers", make_message("customers", "c", 1, 100, ts(8, 0)))
    with caplog.at_level(logging.INFO):
        batch = audit(ctx, staged_batch(ctx))
    lag = gate(batch, "G14")
    assert (lag.passed, lag.action) == (False, "ALERT")
    assert lag.observed == pytest.approx(135.0)
    assert batch.status is S.AUDITED
    assert alerts(caplog) == [("G14_SOURCE_LAG", "WARNING")]


def test_audit_needs_a_staged_batch(ctx: PipelineContext) -> None:
    clean_feed(ctx)
    batch_id = start_batch(ctx, "test").batch_id
    with pytest.raises(BatchStateError):
        audit(ctx, batch_id)
    extract(ctx, batch_id)
    with pytest.raises(BatchStateError):
        audit(ctx, batch_id)
