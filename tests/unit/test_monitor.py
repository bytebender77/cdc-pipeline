from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from builders import make_batch
from fakes import FakeConnection, StubConnect, StubSource, lag, status

from cdc_pipeline.config import Settings
from cdc_pipeline.errors import ConnectorError, KafkaIOError
from cdc_pipeline.monitor import (
    alert_failures,
    check_connector_health,
    check_consumer_lag,
    check_pipeline_freshness,
    check_quarantine_rate_24h,
    check_slot_lag,
    check_unresolved_fact_keys,
    query_slot_lag_bytes,
    run_monitor,
)
from cdc_pipeline.pipeline.batch_store import BatchStore
from cdc_pipeline.types import BatchStatus, GateResult, PartitionLag
from cdc_pipeline.warehouse.duckdb_adapter import DuckDBWarehouse

NOW = datetime(2026, 12, 9, 12, 0, 0, tzinfo=UTC)
S = BatchStatus


# M1 -----------------------------------------------------------------------------------------


def store_with(wh: DuckDBWarehouse, *batches: Any) -> BatchStore:
    store = BatchStore(wh)
    for batch in batches:
        store.create(batch)
    return store


@pytest.mark.parametrize(("minutes_ago", "passed"), [(19, True), (20, True), (21, False)])
def test_freshness_threshold(duckdb_wh: DuckDBWarehouse, minutes_ago: int, passed: bool) -> None:
    started = NOW - timedelta(minutes=minutes_ago + 1)  # finishes one minute later
    store = store_with(duckdb_wh, make_batch("b_20261209T110000_aaaaaa", S.COMMITTED, started))
    result = check_pipeline_freshness(store, NOW, 20)
    assert (result.gate_id, result.action, result.passed) == ("M1", "ALERT", passed)
    assert result.observed == pytest.approx(minutes_ago)
    assert result.threshold == 20


def test_an_empty_batch_counts_as_fresh(duckdb_wh: DuckDBWarehouse) -> None:
    store = store_with(
        duckdb_wh, make_batch("b_20261209T115000_aaaaaa", S.EMPTY, NOW - timedelta(minutes=5))
    )
    assert check_pipeline_freshness(store, NOW, 20).passed


def test_blocked_batches_do_not_count_as_fresh(duckdb_wh: DuckDBWarehouse) -> None:
    store = store_with(
        duckdb_wh,
        make_batch("b_20261209T081000_aaaaaa", S.COMMITTED, NOW - timedelta(hours=4)),
        make_batch("b_20261209T115000_bbbbbb", S.BLOCKED, NOW - timedelta(minutes=5)),
    )
    result = check_pipeline_freshness(store, NOW, 20)
    assert not result.passed and result.observed == pytest.approx(239)


def test_freshness_with_no_batch_ever_fails(duckdb_wh: DuckDBWarehouse) -> None:
    result = check_pipeline_freshness(BatchStore(duckdb_wh), NOW, 20)
    assert not result.passed and result.observed is None
    assert "no batch has finished" in result.message


# M2 -----------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("lags", "passed"), [([lag(5000), lag(5000)], True), ([lag(5000), lag(5001)], False)]
)
def test_consumer_lag_sums_partitions(lags: list[PartitionLag], passed: bool) -> None:
    result = check_consumer_lag(lags, 10_000)
    assert (result.gate_id, result.passed, result.threshold) == ("M2", passed, 10_000)
    assert result.observed == sum(x.lag for x in lags)


def test_consumer_lag_with_nothing_to_read() -> None:
    assert check_consumer_lag([], 10).passed


# M3 -----------------------------------------------------------------------------------------


def fact(order_id: int, placed: datetime, **changes: Any) -> dict[str, Any]:
    row = {
        "order_id": order_id, "customer_id": 1, "product_id": 1, "customer_sk": None,
        "product_sk": 5, "quantity": 1, "status": "paid", "unit_price": None,
        "order_amount": None, "order_placed_at": placed, "order_updated_at": placed,
        "is_deleted": False, "source_lsn": 1, "source_op": "c",
        "batch_id": "b_20261209T100000_aaaaaa", "loaded_at": placed,
    }  # fmt: skip
    return {**row, **changes}


def test_unresolved_keys_wait_out_the_grace_period(duckdb_wh: DuckDBWarehouse) -> None:
    duckdb_wh.insert_rows("fact_orders", [
        fact(1, NOW - timedelta(minutes=59)),  # inside the grace period
        fact(2, NOW - timedelta(minutes=61), customer_sk=7),  # resolved
        fact(3, NOW - timedelta(minutes=61), customer_sk=7, product_sk=7, is_deleted=True),
    ])  # fmt: skip
    assert check_unresolved_fact_keys(duckdb_wh, NOW, 60).passed
    duckdb_wh.insert_rows("fact_orders", [fact(4, NOW - timedelta(minutes=61))])
    result = check_unresolved_fact_keys(duckdb_wh, NOW, 60)
    assert (result.gate_id, result.passed, result.observed, result.entity) == (
        "M3",
        False,
        1,
        "orders",
    )


def test_unresolved_keys_exactly_at_the_grace_boundary(duckdb_wh: DuckDBWarehouse) -> None:
    duckdb_wh.insert_rows("fact_orders", [fact(1, NOW - timedelta(minutes=60))])
    assert check_unresolved_fact_keys(duckdb_wh, NOW, 60).passed  # older than, not as old as


# M4 -----------------------------------------------------------------------------------------


def test_connector_health() -> None:
    assert check_connector_health(status()).passed
    assert not check_connector_health(status("PAUSED")).passed
    assert not check_connector_health(status("RUNNING", "RUNNING", "FAILED")).passed
    assert not check_connector_health({"connector": {"state": "RUNNING"}, "tasks": []}).passed


def test_connector_unreachable_fails_with_the_reason() -> None:
    result = check_connector_health(None, error="connection refused")
    assert (result.gate_id, result.passed) == ("M4", False)
    assert "connection refused" in result.message


# M5 -----------------------------------------------------------------------------------------


@pytest.mark.parametrize(("lag_bytes", "passed"), [(0, True), (1000, True), (1001, False)])
def test_slot_lag_threshold(lag_bytes: int, passed: bool) -> None:
    result = check_slot_lag(lag_bytes, 1000)
    assert (result.gate_id, result.passed, result.observed) == ("M5", passed, lag_bytes)


def test_a_missing_slot_fails() -> None:
    result = check_slot_lag(None, 1000)
    assert not result.passed and "not found" in result.message


def test_query_slot_lag_bytes() -> None:
    from decimal import Decimal

    conn = FakeConnection((Decimal("2048"),))
    assert query_slot_lag_bytes(conn, "cdc_slot") == 2048  # type: ignore[arg-type]
    assert conn.params == ("cdc_slot",) and "pg_replication_slots" in conn.sql
    assert query_slot_lag_bytes(FakeConnection(None), "x") is None  # type: ignore[arg-type]
    assert query_slot_lag_bytes(FakeConnection((None,)), "x") is None  # type: ignore[arg-type]


# M6 -----------------------------------------------------------------------------------------


def committed(batch_id: str, hours_ago: float, staged: int, quarantined: int) -> Any:
    return make_batch(
        batch_id, S.COMMITTED, NOW - timedelta(hours=hours_ago),
        events_staged=staged, events_quarantined=quarantined,
    )  # fmt: skip


def test_quarantine_rate_threshold(duckdb_wh: DuckDBWarehouse) -> None:
    store_with(
        duckdb_wh,
        committed("b_20261209T100000_aaaaaa", 2, 49, 1),
        committed("b_20261209T110000_bbbbbb", 1, 49, 1),
    )
    result = check_quarantine_rate_24h(duckdb_wh, NOW, 0.02)
    assert (result.gate_id, result.passed, result.observed) == ("M6", True, 0.02)  # 2 of 100
    assert not check_quarantine_rate_24h(duckdb_wh, NOW, 0.019).passed


def test_quarantine_rate_ignores_old_and_unfinished_batches(duckdb_wh: DuckDBWarehouse) -> None:
    store_with(
        duckdb_wh,
        committed("b_20261208T100000_aaaaaa", 25, 0, 100),  # older than 24 hours
        make_batch(
            "b_20261209T110000_bbbbbb",
            S.BLOCKED,
            NOW - timedelta(hours=1),
            events_staged=0,
            events_quarantined=50,
        ),
        committed("b_20261209T111000_cccccc", 1, 100, 0),
    )
    result = check_quarantine_rate_24h(duckdb_wh, NOW, 0.02)
    assert result.passed and result.observed == 0.0


def test_quarantine_rate_with_no_events_passes(duckdb_wh: DuckDBWarehouse) -> None:
    result = check_quarantine_rate_24h(duckdb_wh, NOW, 0.02)
    assert result.passed and result.observed is None


# run_monitor --------------------------------------------------------------------------------


def healthy_stack(duckdb_wh: DuckDBWarehouse) -> dict[str, Any]:
    store_with(duckdb_wh, committed("b_20261209T115000_aaaaaa", 0.2, 10, 0))
    return {
        "wh": duckdb_wh,
        "source": StubSource([lag(10)]),
        "connect": StubConnect(status()),
        "slot_lag_fn": lambda: 100,
        "now": NOW,
    }


def test_run_monitor_returns_six_results(settings: Settings, duckdb_wh: DuckDBWarehouse) -> None:
    results = run_monitor(settings, **healthy_stack(duckdb_wh))
    assert [r.gate_id for r in results] == ["M1", "M2", "M3", "M4", "M5", "M6"]
    assert all(r.passed for r in results), [r.message for r in results if not r.passed]


def test_one_failing_check_does_not_stop_the_others(
    settings: Settings, duckdb_wh: DuckDBWarehouse
) -> None:
    stack = healthy_stack(duckdb_wh)

    def broken() -> int | None:
        raise OSError("source database is down")

    stack["slot_lag_fn"] = broken
    stack["source"] = StubSource(KafkaIOError("broker not available"))
    results = run_monitor(settings, **stack)
    assert [r.passed for r in results] == [True, False, True, True, False, True]
    assert "KafkaIOError: broker not available" in results[1].message
    assert "OSError: source database is down" in results[4].message
    assert (results[1].gate_id, results[1].name) == ("M2", "consumer_lag")


def test_a_connect_outage_fails_m4_with_the_reason(
    settings: Settings, duckdb_wh: DuckDBWarehouse
) -> None:
    stack = healthy_stack(duckdb_wh)
    stack["connect"] = StubConnect(ConnectorError("connection refused"))
    results = run_monitor(settings, **stack)
    assert not results[3].passed and "connection refused" in results[3].message
    assert sum(not r.passed for r in results) == 1


def test_alerts_one_per_failed_check(caplog: pytest.LogCaptureFixture) -> None:
    results = [
        GateResult("M1", "pipeline_freshness", "ALERT", False, None, 30.0, 20.0, "old"),
        GateResult("M2", "consumer_lag", "ALERT", True, None, 1.0, 10.0, "fine"),
        GateResult("M5", "slot_lag", "ALERT", False, None, None, 5.0, "missing"),
    ]
    with caplog.at_level("WARNING"):
        assert alert_failures(results, None) == 2
    codes = [(r.code, r.severity) for r in caplog.records if getattr(r, "alert", False)]
    assert codes == [("M1_PIPELINE_FRESHNESS", "WARNING"), ("M5_SLOT_LAG", "WARNING")]
    assert alert_failures(results[1:2], None) == 0
