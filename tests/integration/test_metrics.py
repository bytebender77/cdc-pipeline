"""Metrics from synthetic batches and staging rows, with numbers worked out by hand."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from builders import make_batch, make_stg_row

from cdc_pipeline.metrics import (
    LatencyStats,
    MetricsReport,
    compute_metrics,
    format_report,
    percentile,
)
from cdc_pipeline.types import BatchStatus
from cdc_pipeline.warehouse.duckdb_adapter import DuckDBWarehouse

S = BatchStatus
T0 = datetime(2026, 12, 9, 10, 0, 0, tzinfo=UTC)
NOW = T0 + timedelta(hours=1)  # a one hour window: 3600 s


def at(minutes: float) -> datetime:
    return T0 + timedelta(minutes=minutes)


def add_batch(
    wh: DuckDBWarehouse, batch_id: str, status: BatchStatus, start: float, **changes: object
) -> None:
    from cdc_pipeline.pipeline.batch_store import BatchStore

    BatchStore(wh).create(make_batch(batch_id, status, at(start), **changes))


def stage(wh: DuckDBWarehouse, batch_id: str, delays_s: list[int], commit_min: float) -> None:
    """customer events that happened `delays_s` before the batch committed."""
    rows = [
        make_stg_row(
            "customers", "c", i + 1, 100 + i, at(commit_min) - timedelta(seconds=d), i, batch_id
        )
        for i, d in enumerate(delays_s)
    ]
    wh.insert_rows("stg_customers", rows)


@pytest.fixture
def synthetic(duckdb_wh: DuckDBWarehouse) -> DuckDBWarehouse:
    wh = duckdb_wh
    common: dict[str, object] = {"events_skipped": 0, "events_applied": 0, "events_noop": 0}
    # b1: 10 min -> started 00:00, committed 00:02 (120 s), 100 events, 98 staged, 2 quarantined
    add_batch(
        wh,
        "b_20261209T100000_000001",
        S.COMMITTED,
        0,
        committed_at=at(2),
        events_total=101,
        events_staged=98,
        events_quarantined=2,
        step_durations_ms={"extract": 1000, "publish": 400},
        **{**common, "events_skipped": 1},  # a tombstone: counted in events_total, not judged
    )
    # b2: started 00:05, committed 00:06 (60 s), 300 events, all staged
    add_batch(
        wh,
        "b_20261209T100500_000002",
        S.COMMITTED,
        5,
        committed_at=at(6),
        events_total=300,
        events_staged=300,
        events_quarantined=0,
        step_durations_ms={"extract": 3000, "publish": 600},
        **common,
    )
    # b3: started 00:10, committed 00:12 (120 s), 200 events, 190 staged, 10 quarantined
    add_batch(
        wh,
        "b_20261209T101000_000003",
        S.COMMITTED,
        10,
        committed_at=at(12),
        events_total=200,
        events_staged=190,
        events_quarantined=10,
        step_durations_ms={"extract": 2000},
        **common,
    )
    add_batch(
        wh, "b_20261209T102000_000004", S.BLOCKED, 20, events_total=999, events_quarantined=999
    )
    add_batch(wh, "b_20261209T103000_000005", S.EMPTY, 30)
    add_batch(wh, "b_20261209T104000_000006", S.ABANDONED, 40)
    # outside the window: started before it
    add_batch(
        wh,
        "b_20261209T090000_000000",
        S.COMMITTED,
        -60,
        committed_at=at(-58),
        events_total=5000,
        events_staged=5000,
        events_quarantined=0,
        **common,
    )
    stage(wh, "b_20261209T100000_000001", [10, 20, 30, 40], 2)
    stage(wh, "b_20261209T100500_000002", [50, 60], 6)
    stage(wh, "b_20261209T101000_000003", [100, 200], 12)
    stage(wh, "b_20261209T102000_000004", [9999], 22)  # blocked batch: not measured
    wh.insert_rows(
        "stg_customers",
        [make_stg_row("customers", "r", 77, 1, at(0), 0, "b_20261209T100000_000001")],
    )  # a snapshot read: its age says nothing about the pipeline
    return wh


def test_percentile_is_linear_interpolation() -> None:
    assert percentile([], 50) is None
    assert percentile([7], 95) == 7
    assert percentile([1, 2, 3, 4], 50) == 2.5
    assert percentile([4, 1, 3, 2], 50) == 2.5  # order does not matter
    assert percentile(list(range(1, 101)), 95) == pytest.approx(95.05)
    assert percentile([10, 20], 0) == 10 and percentile([10, 20], 100) == 20


def test_exact_numbers(synthetic: DuckDBWarehouse) -> None:
    report = compute_metrics(synthetic, T0, NOW)
    assert report.batches_by_status == {"ABANDONED": 1, "BLOCKED": 1, "COMMITTED": 3, "EMPTY": 1}
    assert (report.events_total, report.events_staged, report.events_quarantined) == (601, 588, 12)
    assert report.quarantine_rate == pytest.approx(
        12 / 600
    )  # of the 600 judged; one more was a tombstone
    # latencies of the 8 non-snapshot events in committed batches:
    # 10 20 30 40 50 60 100 200 -> p50 = (40+50)/2, p95 at position 6.65 = 100 + 0.65*100
    assert report.e2e_latency == LatencyStats(count=8, p50_s=45.0, p95_s=165.0, max_s=200.0)
    # per batch: 101/120, 300/60, 200/120 -> sorted 0.8333, 1.6667, 5.0 -> median 1.6667
    assert report.batch_throughput_eps_p50 == pytest.approx(100 / 60)
    assert report.sustained_eps == pytest.approx(601 / 3600)
    assert report.step_duration_ms_p50 == {"extract": 2000.0, "publish": 500.0}
    assert report.recovery_time_s is None
    assert (report.window_start, report.window_end) == (T0, NOW)


def test_sustained_throughput_is_per_second_of_the_window(synthetic: DuckDBWarehouse) -> None:
    report = compute_metrics(synthetic, T0 - timedelta(minutes=30), NOW)  # 5400 s, same batches
    assert report.events_total == 601
    assert report.sustained_eps == pytest.approx(601 / 5400)


def test_a_window_without_batches(duckdb_wh: DuckDBWarehouse) -> None:
    report = compute_metrics(duckdb_wh, T0, NOW)
    assert report.batches_by_status == {} and report.events_total == 0
    assert report.quarantine_rate is None and report.batch_throughput_eps_p50 is None
    assert report.e2e_latency == LatencyStats(0, None, None, None)
    assert report.sustained_eps == 0.0


def test_the_window_must_have_a_length(duckdb_wh: DuckDBWarehouse) -> None:
    with pytest.raises(ValueError, match="before"):
        compute_metrics(duckdb_wh, NOW, NOW)


@pytest.mark.parametrize(
    ("cleared_minutes", "expected_s"),
    [
        (3, 180.0),  # b2 started at 5 and committed at 6: 3 minutes after the fault cleared
        (5.5, 390.0),  # b2 started before the fault cleared, so the next is b3 (commit at 12)
        (-1, 180.0),  # b1 started at 0, after -1: committed at 2 -> 3 min
        (11, None),  # nothing committed after it in the window
    ],
)
def test_recovery_time(
    synthetic: DuckDBWarehouse, cleared_minutes: float, expected_s: float | None
) -> None:
    report = compute_metrics(synthetic, T0 - timedelta(hours=2), NOW, at(cleared_minutes))
    assert report.recovery_time_s == expected_s


def test_the_markdown_report(synthetic: DuckDBWarehouse) -> None:
    report = compute_metrics(synthetic, T0, NOW, fault_cleared_at=at(3))
    assert (
        format_report(report, "markdown")
        == """\
| Metric | Value |
|---|---|
| Window start | 2026-12-09T10:00:00.000000Z |
| Window end | 2026-12-09T11:00:00.000000Z |
| Events in committed batches | 601 |
| Events staged | 588 |
| Events quarantined | 12 |
| Quarantine rate | 2.00 % |
| End-to-end latency, events measured | 8 |
| End-to-end latency p50 | 45.0 s |
| End-to-end latency p95 | 165.0 s |
| End-to-end latency max | 200.0 s |
| Batch throughput p50 | 1.67 events/s |
| Sustained throughput | 0.167 events/s |
| Recovery time | 180.0 s |

| Batch status | Count |
|---|---|
| ABANDONED | 1 |
| BLOCKED | 1 |
| COMMITTED | 3 |
| EMPTY | 1 |

| Step | p50 duration (ms) |
|---|---|
| extract | 2000 |
| publish | 500 |"""
    )


def test_text_and_json_reports(synthetic: DuckDBWarehouse) -> None:
    import json

    report = compute_metrics(synthetic, T0, NOW)
    text = format_report(report, "text")
    assert "Quarantine rate: 2.00 %" in text and "Batches COMMITTED: 3" in text
    assert "Step extract p50: 2000 ms" in text and "Recovery time: n/a" in text
    data = json.loads(format_report(report, "json"))
    assert data["events_total"] == 601 and data["e2e_latency"]["p95_s"] == 165.0
    assert data["recovery_time_s"] is None and data["window_start"].endswith("Z")
    assert data["step_duration_ms_p50"] == {"extract": 2000.0, "publish": 500.0}


def test_an_empty_report_says_n_a() -> None:
    report = MetricsReport(
        T0, NOW, {}, 0, 0, 0, None, LatencyStats(0, None, None, None), None, 0.0, {}, None
    )
    markdown = format_report(report, "markdown")
    assert "| Quarantine rate | n/a |" in markdown and "| none | 0 |" in markdown
