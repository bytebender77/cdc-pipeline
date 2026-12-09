from __future__ import annotations

import json
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from builders import make_batch
from fakes import FakeConnection, StubSource, lag, status

from cdc_pipeline import cli
from cdc_pipeline.cli import main
from cdc_pipeline.pipeline.batch_store import BatchStore
from cdc_pipeline.types import BatchStatus
from cdc_pipeline.warehouse.duckdb_adapter import DuckDBWarehouse


@pytest.fixture
def stack(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A file warehouse with one fresh batch, and every outside service replaced by a stub."""
    path = tmp_path / "w.duckdb"
    now = datetime.now(UTC)
    with DuckDBWarehouse(path) as warehouse:
        warehouse.create_tables()
        BatchStore(warehouse).create(
            make_batch(
                "b_20261209T101500_3fa9c2", BatchStatus.COMMITTED, now - timedelta(minutes=3)
            )
        )
    monkeypatch.setenv("DUCKDB_PATH", str(path))
    monkeypatch.setenv("WAREHOUSE_BACKEND", "duckdb")
    monkeypatch.setenv("CONTRACTS_DIR", str(Path(__file__).resolve().parents[2] / "contracts"))
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "")
    monkeypatch.setattr(cli, "make_event_source", lambda settings: StubSource([lag(5)]))

    class Connect:
        def __init__(self, url: str) -> None:
            pass

        def connector_status(self, name: str) -> dict[str, Any]:
            return status()

    monkeypatch.setattr(cli, "ConnectClient", Connect)

    @contextmanager
    def connection(settings: Any) -> Iterator[FakeConnection]:
        yield FakeConnection((0,))

    monkeypatch.setattr(cli, "_source_connection", connection)
    return path


def test_monitor_prints_six_results_and_exits_0_when_healthy(
    stack: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["monitor", "--fail-on-alert"]) == 0
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [x["gate_id"] for x in lines] == ["M1", "M2", "M3", "M4", "M5", "M6"]
    assert all(x["passed"] for x in lines)


def test_a_failed_check_alerts_and_only_fails_the_exit_code_on_request(
    stack: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
) -> None:  # fmt: skip
    monkeypatch.setattr(cli, "make_event_source", lambda settings: StubSource([lag(10_001)]))
    with caplog.at_level("WARNING"):
        assert main(["monitor"]) == 0
    assert main(["monitor", "--fail-on-alert"]) == 3
    first = [json.loads(x) for x in capsys.readouterr().out.splitlines()[:6]]
    assert [x["passed"] for x in first] == [True, False, True, True, True, True]
    alerts = [r.code for r in caplog.records if getattr(r, "alert", False)]
    assert alerts == ["M2_CONSUMER_LAG"] * 2  # one per failed check, per run


def test_housekeeping_prints_the_counts(stack: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["housekeeping"]) == 0
    assert json.loads(capsys.readouterr().out) == {
        "stg_customers": 0,
        "stg_products": 0,
        "stg_orders": 0,
    }
