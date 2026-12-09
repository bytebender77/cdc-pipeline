"""The M1 to M6 checks that run on a schedule, apart from any batch (docs/DESIGN.md §8.1)."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

from cdc_pipeline.alerts import emit_alert
from cdc_pipeline.config import Settings
from cdc_pipeline.connector import ConnectClient, is_running
from cdc_pipeline.errors import ConnectorError
from cdc_pipeline.kafka_io import EventSource
from cdc_pipeline.pipeline.batch_store import BatchStore
from cdc_pipeline.types import Entity, GateResult, PartitionLag
from cdc_pipeline.warehouse.base import WarehouseAdapter
from cdc_pipeline.warehouse.sql_templates import MONITOR_QUARANTINE_24H, MONITOR_UNRESOLVED_KEYS

if TYPE_CHECKING:
    import psycopg


def _result(
    gate_id: str,
    name: str,
    passed: bool,
    message: str,
    observed: float | None,
    threshold: float | None,
    entity: Entity | None = None,
) -> GateResult:
    return GateResult(gate_id, name, "ALERT", passed, entity, observed, threshold, message)


def check_pipeline_freshness(store: BatchStore, now: datetime, max_minutes: int) -> GateResult:
    """M1: the newest finished batch, empty ones included, is recent."""
    latest = store.latest_success()
    if latest is None or latest.finished_at is None:
        return _result(
            "M1", "pipeline_freshness", False, "no batch has finished yet", None, max_minutes
        )
    minutes = (now - latest.finished_at).total_seconds() / 60
    message = f"last batch finished {minutes:.1f} minutes ago"
    return _result(
        "M1", "pipeline_freshness", minutes <= max_minutes, message, minutes, max_minutes
    )


def check_consumer_lag(lags: Sequence[PartitionLag], max_events: int) -> GateResult:
    """M2: events waiting in Kafka, summed over all partitions."""
    total = sum(lag.lag for lag in lags)
    message = f"{total} events are waiting across {len(lags)} partitions"
    return _result("M2", "consumer_lag", total <= max_events, message, total, max_events)


def check_unresolved_fact_keys(
    wh: WarehouseAdapter, now: datetime, grace_minutes: int
) -> GateResult:
    """M3: orders still without a customer or product key after the grace period."""
    cutoff = now - timedelta(minutes=grace_minutes)
    [row] = wh.query(MONITOR_UNRESOLVED_KEYS, {"cutoff": cutoff})
    count = int(row["violations"])
    message = (
        f"{count} orders have had no customer or product key for over {grace_minutes} minutes"
        if count
        else "every older order has its keys"
    )
    return _result("M3", "unresolved_fact_keys", count == 0, message, count, 0, "orders")


def check_connector_health(
    status: Mapping[str, Any] | None, error: str | None = None
) -> GateResult:
    """M4: the connector and its task are RUNNING. `status` is None if Connect did not answer."""
    if status is None:
        reason = error or "no status"
        return _result("M4", "connector_health", False, f"Kafka Connect: {reason}", None, None)
    healthy = is_running(status)
    message = "connector and task are RUNNING" if healthy else f"connector is not healthy: {status}"
    return _result("M4", "connector_health", healthy, message, None, None)


def check_slot_lag(lag_bytes: int | None, max_bytes: int) -> GateResult:
    """M5: how much WAL the replication slot holds back."""
    if lag_bytes is None:
        return _result("M5", "slot_lag", False, "replication slot not found", None, max_bytes)
    message = f"the slot holds back {lag_bytes} bytes of WAL"
    return _result("M5", "slot_lag", lag_bytes <= max_bytes, message, lag_bytes, max_bytes)


def check_quarantine_rate_24h(wh: WarehouseAdapter, now: datetime, max_rate: float) -> GateResult:
    """M6: share of events quarantined over the last 24 hours of committed batches."""
    [row] = wh.query(MONITOR_QUARANTINE_24H, {"since": now - timedelta(hours=24)})
    staged, quarantined = int(row["staged"]), int(row["quarantined"])
    if staged + quarantined == 0:
        return _result("M6", "quarantine_rate_24h", True, "no events in 24 hours", None, max_rate)
    rate = quarantined / (staged + quarantined)
    message = f"{quarantined} of {staged + quarantined} events were quarantined in 24 hours"
    return _result("M6", "quarantine_rate_24h", rate <= max_rate, message, rate, max_rate)


def query_slot_lag_bytes(conn: psycopg.Connection[Any], slot_name: str) -> int | None:
    """WAL not yet confirmed by the slot's consumer; None if there is no such slot."""
    row = conn.execute(
        "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) "
        "FROM pg_replication_slots WHERE slot_name = %s",
        (slot_name,),
    ).fetchone()
    if row is None or row[0] is None:
        return None
    return int(row[0])


def _connector_status(
    connect: ConnectClient, name: str
) -> tuple[Mapping[str, Any] | None, str | None]:
    try:
        return connect.connector_status(name), None
    except ConnectorError as exc:
        return None, str(exc)


def run_monitor(
    settings: Settings,
    wh: WarehouseAdapter,
    source: EventSource,
    connect: ConnectClient,
    slot_lag_fn: Callable[[], int | None],
    now: datetime,
) -> list[GateResult]:
    """All six checks. One that cannot run counts as failed, so a broken monitor is never silent."""

    def m4() -> GateResult:
        status, error = _connector_status(connect, settings.connector_name)
        return check_connector_health(status, error)

    checks: list[tuple[str, str, Callable[[], GateResult]]] = [
        ("M1", "pipeline_freshness", lambda: check_pipeline_freshness(
            BatchStore(wh), now, settings.freshness_alert_minutes)),
        ("M2", "consumer_lag", lambda: check_consumer_lag(
            source.lag(settings.topics), settings.consumer_lag_alert_events)),
        ("M3", "unresolved_fact_keys", lambda: check_unresolved_fact_keys(
            wh, now, settings.unresolved_key_grace_minutes)),
        ("M4", "connector_health", m4),
        ("M5", "slot_lag", lambda: check_slot_lag(slot_lag_fn(), settings.slot_lag_alert_bytes)),
        ("M6", "quarantine_rate_24h", lambda: check_quarantine_rate_24h(
            wh, now, settings.quarantine_rate_alert_24h)),
    ]  # fmt: skip
    results = []
    for gate_id, name, check in checks:
        try:
            results.append(check())
        except Exception as exc:
            message = f"the check could not run: {type(exc).__name__}: {exc}"
            results.append(_result(gate_id, name, False, message, None, None))
    return results


def alert_failures(results: Sequence[GateResult], webhook_url: str | None) -> int:
    """One alert per failed check; returns how many."""
    failed = [r for r in results if not r.passed]
    for result in failed:
        emit_alert(
            f"{result.gate_id}_{result.name.upper()}",
            result.message,
            severity="WARNING",
            context={"observed": result.observed, "threshold": result.threshold},
            webhook_url=webhook_url,
        )
    return len(failed)
