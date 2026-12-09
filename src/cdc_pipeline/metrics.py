"""Pipeline metrics, computed from `batch_metadata` and the staging tables (docs/DESIGN.md §17).

Nothing here is estimated: every number comes from rows the pipeline wrote. Only COMMITTED
batches count towards events, latency and throughput, because only they reached the warehouse.
Staging rows are purged after STAGING_RETENTION_DAYS, so latency covers what is still staged.
"""

from __future__ import annotations

import json
import math
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from fractions import Fraction
from typing import Any, Literal

from cdc_pipeline.timeutil import isoformat_z
from cdc_pipeline.types import BatchRecord, BatchStatus
from cdc_pipeline.warehouse.base import WarehouseAdapter
from cdc_pipeline.warehouse.schema import STAGING_TABLES

_LATENCY_SQL = (
    "SELECT s.source_ts AS source_ts, b.committed_at AS committed_at "
    "FROM {{{stg}}} AS s JOIN {{batch_metadata}} AS b ON b.batch_id = s.batch_id "
    "WHERE b.status = 'COMMITTED' AND b.started_at >= @since AND b.started_at <= @now "
    "AND NOT s.is_snapshot"
)


@dataclass(frozen=True)
class LatencyStats:
    count: int
    p50_s: float | None
    p95_s: float | None
    max_s: float | None


@dataclass(frozen=True)
class MetricsReport:
    window_start: datetime
    window_end: datetime
    batches_by_status: dict[str, int]
    events_total: int
    events_staged: int
    events_quarantined: int
    quarantine_rate: float | None
    e2e_latency: LatencyStats
    batch_throughput_eps_p50: float | None
    sustained_eps: float | None
    step_duration_ms_p50: dict[str, float]
    recovery_time_s: float | None  # only when fault_cleared_at is given


def percentile(values: Sequence[float], p: float) -> float | None:
    """The p-th percentile (0 to 100) by linear interpolation; p=50 is the median."""
    if not values:
        return None
    ordered = sorted(values)
    position = Fraction(p).limit_denominator(10**6) * (len(ordered) - 1) / 100  # exact, no drift
    low, high = math.floor(position), math.ceil(position)
    return float(
        Fraction(ordered[low])
        + (Fraction(ordered[high]) - Fraction(ordered[low])) * (position - low)
    )


def _latency(wh: WarehouseAdapter, since: datetime, now: datetime) -> LatencyStats:
    seconds: list[float] = []
    for table in STAGING_TABLES.values():
        for row in wh.query(_LATENCY_SQL.format(stg=table), {"since": since, "now": now}):
            seconds.append((row["committed_at"] - row["source_ts"]).total_seconds())
    return LatencyStats(
        count=len(seconds),
        p50_s=percentile(seconds, 50),
        p95_s=percentile(seconds, 95),
        max_s=max(seconds, default=None),
    )


def _recovery_time(batches: Sequence[BatchRecord], cleared_at: datetime) -> float | None:
    """From the fault being cleared to the commit of the first batch that started after it."""
    for batch in sorted(batches, key=lambda b: b.started_at):
        if (
            batch.status is BatchStatus.COMMITTED
            and batch.started_at > cleared_at
            and batch.committed_at is not None
        ):
            return (batch.committed_at - cleared_at).total_seconds()
    return None


def compute_metrics(
    wh: WarehouseAdapter,
    since: datetime,
    now: datetime,
    fault_cleared_at: datetime | None = None,
) -> MetricsReport:
    """Metrics of the batches that started in [since, now]."""
    if since >= now:
        raise ValueError("`since` must be before `now`")
    rows = wh.query(
        "SELECT * FROM {batch_metadata} WHERE started_at >= @since AND started_at <= @now",
        {"since": since, "now": now},
    )
    batches = [BatchRecord.from_row(row) for row in rows]
    committed = [b for b in batches if b.status is BatchStatus.COMMITTED]
    by_status: dict[str, int] = defaultdict(int)
    for batch in batches:
        by_status[batch.status.value] += 1

    total = sum(b.events_total or 0 for b in committed)
    staged = sum(b.events_staged or 0 for b in committed)
    quarantined = sum(b.events_quarantined or 0 for b in committed)
    handled = staged + quarantined

    throughput = [
        b.events_total / seconds
        for b in committed
        if b.events_total is not None
        and b.committed_at is not None
        and (seconds := (b.committed_at - b.started_at).total_seconds()) > 0
    ]
    durations: dict[str, list[float]] = defaultdict(list)
    for batch in committed:
        for step, ms in batch.step_durations_ms.items():
            durations[step].append(ms)

    return MetricsReport(
        window_start=since,
        window_end=now,
        batches_by_status=dict(sorted(by_status.items())),
        events_total=total,
        events_staged=staged,
        events_quarantined=quarantined,
        quarantine_rate=quarantined / handled if handled else None,
        e2e_latency=_latency(wh, since, now),
        batch_throughput_eps_p50=percentile(throughput, 50),
        sustained_eps=total / (now - since).total_seconds(),
        step_duration_ms_p50={
            step: percentile(values, 50) or 0.0 for step, values in sorted(durations.items())
        },
        recovery_time_s=None
        if fault_cleared_at is None
        else _recovery_time(batches, fault_cleared_at),
    )


def _fmt(value: float | None, unit: str = "", digits: int = 1) -> str:
    return "n/a" if value is None else f"{value:.{digits}f}{unit}"


def _rows(report: MetricsReport) -> list[tuple[str, str]]:
    latency = report.e2e_latency
    rate = None if report.quarantine_rate is None else report.quarantine_rate * 100
    return [
        ("Window start", isoformat_z(report.window_start)),
        ("Window end", isoformat_z(report.window_end)),
        ("Events in committed batches", str(report.events_total)),
        ("Events staged", str(report.events_staged)),
        ("Events quarantined", str(report.events_quarantined)),
        ("Quarantine rate", _fmt(rate, " %", 2)),
        ("End-to-end latency, events measured", str(latency.count)),
        ("End-to-end latency p50", _fmt(latency.p50_s, " s")),
        ("End-to-end latency p95", _fmt(latency.p95_s, " s")),
        ("End-to-end latency max", _fmt(latency.max_s, " s")),
        ("Batch throughput p50", _fmt(report.batch_throughput_eps_p50, " events/s", 2)),
        ("Sustained throughput", _fmt(report.sustained_eps, " events/s", 3)),
        ("Recovery time", _fmt(report.recovery_time_s, " s")),
    ]


def _as_json(report: MetricsReport) -> dict[str, Any]:
    latency = report.e2e_latency
    return {
        "window_start": isoformat_z(report.window_start),
        "window_end": isoformat_z(report.window_end),
        "batches_by_status": report.batches_by_status,
        "events_total": report.events_total,
        "events_staged": report.events_staged,
        "events_quarantined": report.events_quarantined,
        "quarantine_rate": report.quarantine_rate,
        "e2e_latency": {
            "count": latency.count,
            "p50_s": latency.p50_s,
            "p95_s": latency.p95_s,
            "max_s": latency.max_s,
        },
        "batch_throughput_eps_p50": report.batch_throughput_eps_p50,
        "sustained_eps": report.sustained_eps,
        "step_duration_ms_p50": report.step_duration_ms_p50,
        "recovery_time_s": report.recovery_time_s,
    }


def format_report(report: MetricsReport, fmt: Literal["text", "markdown", "json"]) -> str:
    if fmt == "json":
        return json.dumps(_as_json(report), indent=2)
    statuses = report.batches_by_status or {}
    steps = report.step_duration_ms_p50
    if fmt == "text":
        lines = [f"{label}: {value}" for label, value in _rows(report)]
        lines += [f"Batches {status}: {count}" for status, count in statuses.items()]
        lines += [f"Step {step} p50: {ms:.0f} ms" for step, ms in steps.items()]
        return "\n".join(lines)
    out = ["| Metric | Value |", "|---|---|"]
    out += [f"| {label} | {value} |" for label, value in _rows(report)]
    out += ["", "| Batch status | Count |", "|---|---|"]
    out += [f"| {status} | {count} |" for status, count in statuses.items()] or ["| none | 0 |"]
    out += ["", "| Step | p50 duration (ms) |", "|---|---|"]
    out += [f"| {step} | {ms:.0f} |" for step, ms in steps.items()] or ["| none | n/a |"]
    return "\n".join(out)
