"""`cdc metrics`, `cdc reconcile` and `cdc rebuild-history` on a file warehouse."""

from __future__ import annotations

import json
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from fakes import FakeEventSource, FakeSourceDb, TickingClock
from scenario import batch_one, target_tables

from cdc_pipeline import cli
from cdc_pipeline.cli import main
from cdc_pipeline.config import Settings
from cdc_pipeline.contracts import ContractRegistry
from cdc_pipeline.pipeline.steps import PipelineContext, run_batch
from cdc_pipeline.types import BatchStatus
from cdc_pipeline.warehouse.duckdb_adapter import DuckDBWarehouse

ROOT = Path(__file__).resolve().parents[2]


def source_rows() -> dict[str, FakeSourceDb]:
    return {
        "customers": FakeSourceDb([(1, "Asha Rao", "asha@example.com", "Pune", "silver"),
                                   (2, "Asha Rao", "asha@example.com", "Pune", "gold")]),
        "products": FakeSourceDb([(1, "Widget", "books", "20.00"), (2, "Widget", "books", "5.00")]),
        "orders": FakeSourceDb([(1, 1, 1, 2, "placed"), (2, 2, 2, 1, "shipped"),
                                (3, 2, 1, 1, "placed")]),
    }  # fmt: skip


@pytest.fixture
def stack(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    settings: Settings,
    registry: ContractRegistry,
) -> dict[str, FakeSourceDb]:
    """A file warehouse after one committed batch, and a source database that agrees with it."""
    path = tmp_path / "w.duckdb"
    source = FakeEventSource({(topic, p): [] for topic in settings.topics for p in range(2)})
    clock = TickingClock(start=datetime(2026, 12, 9, 12, 0, 0, tzinfo=UTC))
    with DuckDBWarehouse(path) as wh:
        wh.create_tables()
        ctx = PipelineContext(settings, wh, registry, source, clock)
        batch_one(ctx)
        assert run_batch(ctx).status is BatchStatus.COMMITTED
    monkeypatch.setenv("DUCKDB_PATH", str(path))
    monkeypatch.setenv("WAREHOUSE_BACKEND", "duckdb")
    monkeypatch.setenv("CONTRACTS_DIR", str(ROOT / "contracts"))
    monkeypatch.setattr(cli, "utc_now", lambda: datetime(2026, 12, 9, 13, 0, 0, tzinfo=UTC))
    rows = source_rows()

    class Conn:
        def execute(self, query: Any) -> FakeSourceDb:
            text = query.as_string()
            return next(db for table, db in rows.items() if f'"public"."{table}"' in text).execute(
                query
            )

    @contextmanager
    def connection(settings: Any) -> Iterator[Conn]:
        yield Conn()

    monkeypatch.setattr(cli, "_source_connection", connection)
    return rows


def lines(capsys: pytest.CaptureFixture[str]) -> list[Any]:
    return [json.loads(line) for line in capsys.readouterr().out.splitlines()]


def test_metrics_in_every_format(stack: Any, capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["metrics", "--since-hours", "2", "--format", "json"]) == 0
    data = json.loads(capsys.readouterr().out)
    assert data["batches_by_status"] == {"COMMITTED": 1} and data["events_total"] == 7
    assert data["window_end"] == "2026-12-09T13:00:00.000000Z"
    assert data["window_start"] == "2026-12-09T11:00:00.000000Z"
    assert main(["metrics"]) == 0
    assert "Events in committed batches: 7" in capsys.readouterr().out
    assert (
        main(["metrics", "--format", "markdown", "--fault-cleared-at", "2026-12-09T11:30:00Z"]) == 0
    )
    assert "| Recovery time | " in capsys.readouterr().out


@pytest.mark.parametrize(
    "bad",
    [
        ["--since-hours", "0"],
        ["--since-hours", "x"],
        ["--fault-cleared-at", "yesterday"],
        ["--fault-cleared-at", "2026-12-09T10:00:00"],  # no offset
        ["--format", "xml"],
    ],
)
def test_metrics_usage_errors_exit_2(stack: Any, bad: list[str]) -> None:
    assert main(["metrics", *bad]) == 2


def test_reconcile_ok_prints_one_line_per_entity(
    stack: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["reconcile"]) == 0
    found = lines(capsys)
    assert [(r["entity"], r["ok"]) for r in found] == [
        ("customers", True), ("products", True), ("orders", True),
    ]  # fmt: skip


def test_reconcile_exits_3_on_a_difference(stack: Any, capsys: pytest.CaptureFixture[str]) -> None:
    stack["orders"].rows.append((9, 1, 1, 1, "placed"))
    assert main(["reconcile"]) == 3
    found = {r["entity"]: r for r in lines(capsys)}
    assert found["orders"]["missing_in_warehouse"] == [9] and found["customers"]["ok"]


def test_reconcile_one_entity(stack: Any, capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["reconcile", "--entity", "orders"]) == 0
    assert [r["entity"] for r in lines(capsys)] == ["orders"]
    assert main(["reconcile", "--entity", "nope"]) == 2


def test_rebuild_history_refuses_without_yes(
    stack: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["rebuild-history"]) == 2
    assert capsys.readouterr().out == ""


def test_rebuild_history_with_yes_prints_the_counters(
    stack: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["rebuild-history", "--yes"]) == 0
    counters = json.loads(capsys.readouterr().out)
    assert set(counters) == {"applied", "stale", "no_change", "unknown_delete"}
    assert counters["applied"] == 7


def test_rebuild_history_leaves_the_tables_as_they_were(
    stack: Any, settings: Settings, registry: ContractRegistry, tmp_path: Path
) -> None:
    def snapshot() -> dict[str, Any]:
        with DuckDBWarehouse(tmp_path / "w.duckdb") as wh:
            return target_tables(PipelineContext(settings, wh, registry))

    before = snapshot()
    assert main(["rebuild-history", "--yes"]) == 0
    assert snapshot() == before
