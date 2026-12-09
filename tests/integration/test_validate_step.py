from __future__ import annotations

import json
import logging
from collections import Counter
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from builders import make_envelope
from fakes import FakeEventSource

from cdc_pipeline.cli import build_parser, main
from cdc_pipeline.errors import BatchStateError, EmptyBatchSignal, GateBlockedError
from cdc_pipeline.pipeline.steps import PipelineContext, extract, start_batch, validate
from cdc_pipeline.types import BatchRecord, BatchStatus
from cdc_pipeline.warehouse.duckdb_adapter import DuckDBWarehouse
from cdc_pipeline.warehouse.sql_templates import select_batch_rows

S = BatchStatus
CHANGED = datetime(2026, 12, 9, 9, 0, tzinfo=UTC)
UPDATED = "2026-12-08T08:00:00.000000Z"
ROWS: dict[str, Callable[[int], dict[str, Any]]] = {
    "customers": lambda i: {
        "customer_id": i,
        "name": f"Customer {i}",
        "email": f"c{i}@example.com",
        "city": None,
        "tier": "gold",
        "updated_at": UPDATED,
    },
    "products": lambda i: {
        "product_id": i,
        "name": f"Product {i}",
        "category": "books",
        "price": "19.90",
        "updated_at": UPDATED,
    },
    "orders": lambda i: {
        "order_id": i,
        "customer_id": 1,
        "product_id": 1,
        "quantity": 2,
        "status": "placed",
        "updated_at": UPDATED,
    },
}


def change(entity: str, op: str, key: int, **overrides: Any) -> str:
    row = {**ROWS[entity](key), **overrides}
    return make_envelope(entity, op, row, lsn=1000 + key, ts_ms=int(CHANGED.timestamp() * 1000))


def extracted(ctx: PipelineContext, messages: dict[str, list[str | None]]) -> str:
    assert isinstance(ctx.source, FakeEventSource)
    for entity, values in messages.items():
        ctx.source.append(f"cdc.public.{entity}", 0, *values)
    batch_id = start_batch(ctx, "test").batch_id
    extract(ctx, batch_id)
    return batch_id


def table(ctx: PipelineContext, name: str, batch_id: str) -> list[dict[str, Any]]:
    return ctx.warehouse.query(select_batch_rows(name), {"batch_id": batch_id})


def counters(batch: BatchRecord) -> tuple[int | None, ...]:
    return (
        batch.events_total,
        batch.events_skipped,
        batch.events_staged,
        batch.events_quarantined,
    )


def gate(batch: BatchRecord, gate_id: str, entity: str | None = None) -> Any:
    [found] = [g for g in batch.gate_results if g.gate_id == gate_id and entity in (None, g.entity)]
    return found


def mixed_batch() -> dict[str, list[str | None]]:
    """30 messages: 26 valid, 2 bad rows, 1 tombstone, 1 broken JSON."""
    messages: dict[str, list[str | None]] = {}
    for entity, creates in (("customers", 5), ("products", 6), ("orders", 6)):
        messages[entity] = [change(entity, op, 1) for op in ("r", "c", "u", "d")]
        messages[entity] += [change(entity, "c", key) for key in range(2, 2 + creates - 1)]
    messages["customers"] += [change("customers", "c", 90, email="nope")]
    messages["products"] += [change("products", "u", 91, price="-5.00")]
    messages["orders"] += [None, "{not json"]
    return messages


def test_mixed_batch(ctx: PipelineContext) -> None:
    batch_id = extracted(ctx, mixed_batch())
    batch = validate(ctx, batch_id)

    assert batch.status is S.STAGED
    assert counters(batch) == (30, 1, 26, 3)
    assert batch.max_source_ts == CHANGED
    assert batch.contract_versions == {"customers": 1, "products": 1, "orders": 1}
    assert batch.error_message is None
    assert "validate" in batch.step_durations_ms
    assert Counter(g.gate_id for g in batch.gate_results) == {"G2": 1, "G3": 1, "G8": 3, "G9": 3}
    assert all(g.passed for g in batch.gate_results)

    customers = table(ctx, "stg_customers", batch_id)
    assert [r["source_op"] for r in customers] == ["r", "c", "u", "d", "c", "c", "c", "c"]
    snapshot, created, _, deleted = customers[:4]
    assert (snapshot["is_snapshot"], snapshot["city"], snapshot["tier"]) == (True, None, "gold")
    assert snapshot["event_ts"] == datetime(2026, 12, 8, 8, 0, tzinfo=UTC)  # its updated_at
    assert created["event_ts"] == CHANGED  # the commit time
    assert snapshot["updated_at"] == datetime(2026, 12, 8, 8, 0, tzinfo=UTC)
    assert (deleted["customer_id"], deleted["name"], deleted["updated_at"]) == (1, None, None)
    assert (created["source_lsn"], created["contract_version"]) == (1001, 1)
    assert created["staged_at"] == ctx.now_fn()

    products = table(ctx, "stg_products", batch_id)
    assert (len(products), products[0]["price"]) == (9, Decimal("19.90"))
    assert len(table(ctx, "stg_orders", batch_id)) == 9

    bad = table(ctx, "quarantine_events", batch_id)
    assert [(r["entity"], r["violation_rules"], r["primary_key_value"]) for r in bad] == [
        ("customers", "REGEX", "90"),
        ("orders", "ENVELOPE_INVALID", None),
        ("products", "MIN", "91"),
    ]
    assert bad[1]["message_value"] == "{not json"
    assert json.loads(bad[0]["violations"])[0]["column"] == "email"


def snapshot_of(ctx: PipelineContext, batch_id: str) -> list[Any]:
    names = ("stg_customers", "stg_products", "stg_orders", "quarantine_events")
    return [table(ctx, name, batch_id) for name in names]


def test_validate_again_rewrites_identical_rows(ctx: PipelineContext) -> None:
    batch_id = extracted(ctx, mixed_batch())
    first = validate(ctx, batch_id)
    rows = snapshot_of(ctx, batch_id)
    second = validate(ctx, batch_id)
    assert snapshot_of(ctx, batch_id) == rows
    assert counters(second) == counters(first)
    assert second.gate_results == first.gate_results


def alerts(caplog: pytest.LogCaptureFixture) -> list[tuple[str, str]]:
    return [(r.code, r.severity) for r in caplog.records if getattr(r, "alert", False)]


@pytest.mark.parametrize(
    ("drifted", "gate_id", "rule"),
    [
        ({"loyalty_points": 5}, "G2", "UNKNOWN_COLUMN"),
        ({"tier": ...}, "G3", "MISSING_COLUMN"),
    ],
)
def test_schema_drift_blocks_the_batch(
    ctx: PipelineContext,
    caplog: pytest.LogCaptureFixture,
    drifted: dict[str, Any],
    gate_id: str,
    rule: str,
) -> None:
    row = {**ROWS["customers"](2), **drifted}
    row = {name: value for name, value in row.items() if value is not ...}
    odd = make_envelope("customers", "u", row, lsn=5, ts_ms=1_796_806_800_000)
    batch_id = extracted(ctx, {"customers": [change("customers", "c", 1), odd]})

    with caplog.at_level(logging.INFO), pytest.raises(GateBlockedError) as error:
        validate(ctx, batch_id)

    assert [g.gate_id for g in error.value.failures] == [gate_id]
    batch = ctx.store.get(batch_id)
    assert (batch.status, batch.finished_at) == (S.BLOCKED, ctx.now_fn())
    assert counters(batch) == (2, 0, 1, 1)
    assert batch.error_message is not None and gate_id in batch.error_message
    [held] = table(ctx, "quarantine_events", batch_id)
    assert rule in held["violation_rules"]
    assert len(table(ctx, "stg_customers", batch_id)) == 1
    assert alerts(caplog) == [(f"{gate_id}_{gate(batch, gate_id).name.upper()}", "CRITICAL")]
    with pytest.raises(BatchStateError):
        validate(ctx, batch_id)
    # The line stays stopped: the next batch reads the same events again.
    assert start_batch(ctx, "test").offset_ranges == batch.offset_ranges


def mostly_good_customers() -> dict[str, list[str | None]]:
    good: list[str | None] = [change("customers", "c", key) for key in range(1, 23)]
    bad = [change("customers", "c", key, tier="platinum") for key in range(23, 26)]
    return {"customers": good + bad}


def test_high_quarantine_rate_blocks(ctx: PipelineContext) -> None:
    batch_id = extracted(ctx, mostly_good_customers())
    with pytest.raises(GateBlockedError) as error:
        validate(ctx, batch_id)
    assert [(g.gate_id, g.entity) for g in error.value.failures] == [("G8", "customers")]
    batch = ctx.store.get(batch_id)
    assert (batch.status, counters(batch)) == (S.BLOCKED, (25, 0, 22, 3))
    assert gate(batch, "G8", "customers").observed == pytest.approx(0.12)


def test_override_lets_the_batch_through_and_records_it(
    ctx: PipelineContext, caplog: pytest.LogCaptureFixture
) -> None:
    batch_id = extracted(ctx, mostly_good_customers())
    with caplog.at_level(logging.INFO):
        batch = validate(ctx, batch_id, frozenset({"G8"}))
    assert batch.status is S.STAGED
    stored = gate(batch, "G8", "customers")
    assert (stored.passed, stored.action, stored.overridden) == (False, "ALERT", True)
    assert alerts(caplog) == [("G8_QUARANTINE_RATE", "WARNING")]


def test_mass_delete_blocks(ctx: PipelineContext) -> None:
    orders: list[str | None] = [change("orders", "d", key) for key in range(1, 21)]
    orders += [change("orders", "c", key) for key in range(21, 31)]
    batch_id = extracted(ctx, {"orders": orders})
    with pytest.raises(GateBlockedError) as error:
        validate(ctx, batch_id)
    assert [(g.gate_id, g.entity) for g in error.value.failures] == [("G9", "orders")]
    assert ctx.store.get(batch_id).status is S.BLOCKED
    assert len(table(ctx, "stg_orders", batch_id)) == 30


def test_a_batch_of_only_tombstones(ctx: PipelineContext) -> None:
    batch = validate(ctx, extracted(ctx, {"orders": [None, None]}))
    assert (batch.status, counters(batch), batch.max_source_ts) == (S.STAGED, (2, 2, 0, 0), None)


def test_wrong_status(ctx: PipelineContext) -> None:
    empty = start_batch(ctx, "test").batch_id
    with pytest.raises(EmptyBatchSignal):
        validate(ctx, empty)
    assert isinstance(ctx.source, FakeEventSource)
    ctx.source.append("cdc.public.orders", 0, change("orders", "c", 1))
    started = start_batch(ctx, "test").batch_id
    with pytest.raises(BatchStateError):
        validate(ctx, started)


def test_a_bad_override_changes_nothing(ctx: PipelineContext) -> None:
    batch_id = extracted(ctx, mixed_batch())
    with pytest.raises(ValueError, match="cannot override G2"):
        validate(ctx, batch_id, frozenset({"G2"}))
    assert ctx.store.get(batch_id).status is S.EXTRACTED
    assert table(ctx, "stg_customers", batch_id) == []


BATCH_ID = "b_20261209T101500_3fa9c2"


@pytest.mark.parametrize(
    ("text", "expected"),
    [("", set()), ("G9", {"G9"}), ("G8, G9", {"G8", "G9"})],
)
def test_cli_allow_gates(text: str, expected: set[str]) -> None:
    argv = ["batch", "validate", "--batch-id", BATCH_ID, "--allow-gates", text]
    assert build_parser().parse_args(argv).allow_gates == expected
    assert build_parser().parse_args(argv[:4]).allow_gates == set()


def test_cli_exit_codes(
    ctx: PipelineContext,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    path = tmp_path / "w.duckdb"
    with DuckDBWarehouse(path) as warehouse:
        warehouse.create_tables()
        ctx.warehouse = warehouse
        batch_id = extracted(ctx, mostly_good_customers())
    monkeypatch.setenv("DUCKDB_PATH", str(path))
    monkeypatch.setenv("WAREHOUSE_BACKEND", "duckdb")
    monkeypatch.setenv("CONTRACTS_DIR", str(Path(__file__).resolve().parents[2] / "contracts"))
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "")
    command = ["batch", "validate", "--batch-id", batch_id]

    assert main([*command, "--allow-gates", "G2"]) == 2
    assert "cannot override G2" in capsys.readouterr().err
    assert main(command) == 3
    assert "blocked by gates: G8" in capsys.readouterr().err
    assert main(command) == 4  # BLOCKED is final
