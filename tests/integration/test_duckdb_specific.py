from __future__ import annotations

import json
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import duckdb
import pytest

from cdc_pipeline.cli import main
from cdc_pipeline.config import load_settings
from cdc_pipeline.errors import ConfigError, WarehouseError, WarehouseLockedError
from cdc_pipeline.warehouse.duckdb_adapter import DuckDBWarehouse
from cdc_pipeline.warehouse.factory import make_warehouse
from cdc_pipeline.warehouse.schema import TABLES


def test_params_are_rewritten_and_filtered(duckdb_wh: DuckDBWarehouse) -> None:
    rows = duckdb_wh.query(
        "SELECT @a AS a, @b_c AS b, 'someone@example.com' AS email",
        {"a": 1, "b_c": "z", "unused": 5},
    )
    assert rows == [{"a": 1, "b": "z", "email": "someone@example.com"}]


def test_similar_parameter_names_do_not_collide(duckdb_wh: DuckDBWarehouse) -> None:
    rows = duckdb_wh.query("SELECT @id AS x, @id_2 AS y", {"id": 1, "id_2": 2})
    assert rows == [{"x": 1, "y": 2}]


@pytest.mark.parametrize("value", [None, [1], datetime(2026, 12, 9)])
def test_unusable_params_are_rejected(duckdb_wh: DuckDBWarehouse, value: Any) -> None:
    with pytest.raises(ValueError):
        duckdb_wh.query("SELECT @a", {"a": value})


def test_missing_param_is_an_error(duckdb_wh: DuckDBWarehouse) -> None:
    with pytest.raises(WarehouseError):
        duckdb_wh.query("SELECT @a", {})


def test_timestamps_are_stored_naive_utc(duckdb_wh: DuckDBWarehouse) -> None:
    india = timezone(timedelta(hours=5, minutes=30))
    row: dict[str, Any] = dict.fromkeys(TABLES["raw_cdc_events"].column_names)
    row.update(batch_id="b", kafka_topic="t", kafka_partition=0, kafka_offset=0)
    row["extracted_at"] = datetime(2026, 12, 9, 15, 30, tzinfo=india)
    duckdb_wh.insert_rows("raw_cdc_events", [row])
    [stored] = duckdb_wh.query(
        "SELECT typeof(extracted_at) AS kind, CAST(extracted_at AS VARCHAR) AS text, extracted_at "
        "FROM {raw_cdc_events}"
    )
    assert (stored["kind"], stored["text"]) == ("TIMESTAMP", "2026-12-09 10:00:00")
    assert stored["extracted_at"] == datetime(2026, 12, 9, 10, 0, tzinfo=UTC)
    assert stored["extracted_at"].tzinfo is UTC


def test_locked_file_gives_up_after_the_timeout(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    attempts = []

    def locked(*args: Any, **kwargs: Any) -> None:
        attempts.append(1)
        raise duckdb.IOException("Could not set lock")

    monkeypatch.setattr(duckdb, "connect", locked)
    started = time.monotonic()
    with pytest.raises(WarehouseLockedError, match="stayed locked"):
        DuckDBWarehouse(tmp_path / "w.duckdb", lock_timeout_s=0.1)
    assert 0.1 <= time.monotonic() - started < 2
    assert len(attempts) >= 2


def test_other_open_errors_are_not_retried(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    attempts = []

    def broken(*args: Any, **kwargs: Any) -> None:
        attempts.append(1)
        raise duckdb.IOException("disk is on fire")

    monkeypatch.setattr(duckdb, "connect", broken)
    with pytest.raises(WarehouseError, match="cannot open") as error:
        DuckDBWarehouse(tmp_path / "w.duckdb")
    assert not isinstance(error.value, WarehouseLockedError)
    assert len(attempts) == 1


@pytest.fixture
def held(tmp_path: Path) -> Iterator[tuple[Path, subprocess.Popen[str]]]:
    """A database file that another process has open."""
    path = tmp_path / "held.duckdb"
    code = (
        "import duckdb, sys; db = duckdb.connect(sys.argv[1]); "
        "print('ready', flush=True); sys.stdin.read()"
    )
    holder = subprocess.Popen(
        [sys.executable, "-c", code, str(path)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    assert holder.stdout is not None and holder.stdout.readline().strip() == "ready"
    yield path, holder
    holder.kill()
    holder.wait()


def test_a_real_lock_from_another_process(
    held: tuple[Path, subprocess.Popen[str]],
) -> None:
    path, holder = held
    with pytest.raises(WarehouseLockedError):
        DuckDBWarehouse(path, lock_timeout_s=0.1)
    threading.Timer(0.3, holder.kill).start()
    with DuckDBWarehouse(path, lock_timeout_s=10) as warehouse:  # waits, then gets it
        warehouse.create_tables()


def test_read_only(tmp_path: Path) -> None:
    path = tmp_path / "nested" / "w.duckdb"
    with pytest.raises(WarehouseError, match="init-warehouse"):
        DuckDBWarehouse(path, read_only=True)
    assert not path.exists()
    with DuckDBWarehouse(path) as warehouse:  # creates the folder
        warehouse.create_tables()
    with DuckDBWarehouse(path, read_only=True) as warehouse:
        assert warehouse.query("SELECT COUNT(*) AS n FROM {fact_orders}") == [{"n": 0}]
        with pytest.raises(WarehouseError):
            warehouse.execute("DELETE FROM {fact_orders}")


def test_factory(tmp_path: Path) -> None:
    settings = load_settings({"DUCKDB_PATH": str(tmp_path / "w.duckdb")})
    with make_warehouse(settings) as warehouse:
        assert warehouse.backend == "duckdb"
    with pytest.raises(ConfigError, match="Phase 11"):
        make_warehouse(load_settings({"WAREHOUSE_BACKEND": "bigquery", "BQ_PROJECT": "p"}))


def test_cli_init_and_query(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "w.duckdb"
    monkeypatch.setenv("DUCKDB_PATH", str(path))
    monkeypatch.setenv("WAREHOUSE_BACKEND", "duckdb")
    assert main(["query", "SELECT 1"]) == 1  # nothing to read yet
    assert main(["init-warehouse"]) == 0
    assert main(["init-warehouse"]) == 0
    assert path.exists() and capsys.readouterr().out == ""

    listing = "SELECT table_name FROM information_schema.tables ORDER BY 1"
    assert main(["query", listing]) == 0
    names = [json.loads(line)["table_name"] for line in capsys.readouterr().out.splitlines()]
    assert names == sorted(TABLES)

    sql = (
        "SELECT 'a@b.com {x}' AS text, CAST(1.5 AS DECIMAL(18,2)) AS money, "
        "DATE '2026-12-09' AS day, TIMESTAMP '2026-12-09 10:00:00' AS at, {'k': 1} AS nested"
    )
    assert main(["query", sql]) == 0
    assert json.loads(capsys.readouterr().out) == {
        "text": "a@b.com {x}",
        "money": "1.50",
        "day": "2026-12-09",
        "at": "2026-12-09T10:00:00.000000Z",
        "nested": {"k": 1},
    }

    assert main(["query", "DELETE FROM fact_orders"]) == 1  # read-only
    assert "read-only" in capsys.readouterr().err
