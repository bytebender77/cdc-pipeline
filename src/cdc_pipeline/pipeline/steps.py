"""The batch steps (DESIGN §12). Audit and publish arrive in Phase 9.

Every step can be run again after a failure: it overwrites its own batch's rows, and an
unexpected error leaves the status where it was.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime

from cdc_pipeline.alerts import emit_alert
from cdc_pipeline.batch_ids import new_batch_id
from cdc_pipeline.config import Settings
from cdc_pipeline.contracts.loader import ContractRegistry
from cdc_pipeline.contracts.validator import (
    envelope_quarantine_row,
    to_quarantine_row,
    to_staging_row,
    validate_event,
)
from cdc_pipeline.envelope import entity_for_topic, normalise
from cdc_pipeline.errors import ConfigError, EnvelopeError, GateBlockedError
from cdc_pipeline.kafka_io import EventSource
from cdc_pipeline.logging_setup import get_logger, log_context
from cdc_pipeline.pipeline.batch_store import BatchStore
from cdc_pipeline.pipeline.state import IN_FLIGHT_STATUSES, require_status
from cdc_pipeline.quality.gates import (
    apply_overrides,
    blocking_failures,
    gate_delete_ratio,
    gate_missing_columns,
    gate_quarantine_rate,
    gate_unknown_columns,
)
from cdc_pipeline.timeutil import utc_now
from cdc_pipeline.types import (
    ENTITIES,
    BatchRecord,
    BatchStatus,
    Entity,
    GateResult,
    RawEvent,
    Row,
    ValidationResult,
)
from cdc_pipeline.warehouse.base import WarehouseAdapter
from cdc_pipeline.warehouse.schema import STAGING_TABLES
from cdc_pipeline.warehouse.sql_templates import select_batch_rows

_log = get_logger(__name__)


@dataclass
class PipelineContext:
    settings: Settings
    warehouse: WarehouseAdapter
    registry: ContractRegistry
    source: EventSource | None = None  # required by start_batch, extract, commit_offsets
    now_fn: Callable[[], datetime] = utc_now

    @property
    def store(self) -> BatchStore:
        return BatchStore(self.warehouse)


@dataclass(frozen=True)
class RecoveryReport:
    committed: tuple[str, ...]  # PUBLISHED batches whose offsets were committed
    abandoned: tuple[str, ...]  # in-flight batches marked ABANDONED


def _source(ctx: PipelineContext) -> EventSource:
    if ctx.source is None:
        raise ConfigError("this step needs a Kafka source")
    return ctx.source


@contextmanager
def _step(
    ctx: PipelineContext, step: str, batch_id: str, now: datetime, started: float | None = None
) -> Iterator[None]:
    """Logs carry the batch and step; the duration is recorded if the body succeeds."""
    if started is None:
        started = time.monotonic()
    with log_context(batch_id=batch_id, step=step):
        yield
        duration_ms = round((time.monotonic() - started) * 1000)
        ctx.store.add_step_duration(batch_id, step, duration_ms, now)
        _log.info("step finished", extra={"duration_ms": duration_ms})


def _commit(ctx: PipelineContext, batch: BatchRecord, now: datetime) -> None:
    _source(ctx).commit(batch.offset_ranges)
    ctx.store.update(batch.batch_id, now=now, status=BatchStatus.COMMITTED, committed_at=now)


def recover(ctx: PipelineContext) -> RecoveryReport:
    """Finish or drop whatever an earlier run left behind (DESIGN §11.3).

    Safe only because one loader runs at a time.
    """
    committed: list[str] = []
    abandoned: list[str] = []
    # Published data is already visible, so roll forward.
    for batch in ctx.store.list_by_status([BatchStatus.PUBLISHED]):
        with log_context(batch_id=batch.batch_id, step="recover"):
            _commit(ctx, batch, ctx.now_fn())
            _log.warning("recovered: committed the offsets of a published batch")
        committed.append(batch.batch_id)
    # Nothing was published, so roll back: the next batch reads the same events again.
    for batch in ctx.store.list_by_status(IN_FLIGHT_STATUSES):
        with log_context(batch_id=batch.batch_id, step="recover"):
            ctx.store.update(batch.batch_id, now=ctx.now_fn(), status=BatchStatus.ABANDONED)
            _log.warning("recovered: abandoned an unfinished batch", extra={"was": batch.status})
        abandoned.append(batch.batch_id)
    return RecoveryReport(tuple(committed), tuple(abandoned))


def start_batch(ctx: PipelineContext, triggered_by: str) -> BatchRecord:
    started = time.monotonic()
    source = _source(ctx)
    recover(ctx)
    now = ctx.now_fn()
    batch_id = new_batch_id(now)
    with _step(ctx, "start_batch", batch_id, now, started):
        ranges = tuple(
            source.plan_offsets(ctx.settings.topics, ctx.settings.max_events_per_partition)
        )
        planned = sum(r.count for r in ranges)
        empty = planned == 0
        ctx.store.create(
            BatchRecord(
                batch_id=batch_id,
                status=BatchStatus.EMPTY if empty else BatchStatus.STARTED,
                triggered_by=triggered_by,
                started_at=now,
                updated_at=now,
                finished_at=now if empty else None,
                published_at=None,
                committed_at=None,
                offset_ranges=ranges,
                contract_versions=None,
                events_total=None,
                events_skipped=None,
                events_staged=None,
                events_quarantined=None,
                events_applied=None,
                events_noop=None,
                max_source_ts=None,
                gate_results=(),
                step_durations_ms={},
                error_message=None,
            )
        )
        _log.info("batch planned", extra={"events_planned": planned})
    return ctx.store.get(batch_id)


def extract(ctx: PipelineContext, batch_id: str) -> BatchRecord:
    now = ctx.now_fn()
    with _step(ctx, "extract", batch_id, now):
        batch = ctx.store.get(batch_id)
        require_status(batch, [BatchStatus.STARTED, BatchStatus.EXTRACTED])
        events = _source(ctx).read_range(
            batch.offset_ranges, batch_id, ctx.settings.extract_timeout_seconds
        )
        ctx.warehouse.replace_batch_rows(
            "raw_cdc_events", batch_id, [event.to_row() for event in events]
        )
        ctx.store.update(batch_id, now=now, status=BatchStatus.EXTRACTED, events_total=len(events))
        _log.info("events extracted", extra={"events_total": len(events)})
    return ctx.store.get(batch_id)


@dataclass
class _Checked:
    """A batch's raw events after the contract checks."""

    staged: dict[Entity, list[Row]]
    quarantined: list[Row]
    results: list[ValidationResult]  # every event that could be parsed
    skipped: int = 0  # tombstones


def _check_events(
    ctx: PipelineContext, batch: BatchRecord, events: list[RawEvent], now: datetime
) -> _Checked:
    prefix = ctx.settings.kafka_topic_prefix
    checked = _Checked({entity: [] for entity in ENTITIES}, [], [])
    for raw in events:
        try:
            event = normalise(raw, prefix)
        except EnvelopeError as exc:
            try:
                entity = entity_for_topic(raw.kafka_topic, prefix)
            except EnvelopeError:
                entity = None
            checked.quarantined.append(envelope_quarantine_row(raw, entity, exc, now))
            continue
        if event is None:
            checked.skipped += 1
            continue
        # The batch's start time, not "now", so that a retry gives the same answers.
        result = validate_event(event, ctx.registry.active(event.entity), batch.started_at)
        checked.results.append(result)
        if result.ok:
            checked.staged[event.entity].append(to_staging_row(result, batch.batch_id, now))
        else:
            checked.quarantined.append(to_quarantine_row(result, batch.batch_id, now))
    return checked


def _batch_gates(ctx: PipelineContext, checked: _Checked) -> list[GateResult]:
    gates = [gate_unknown_columns(checked.results), gate_missing_columns(checked.results)]
    for entity in ENTITIES:
        quality = ctx.registry.active(entity).quality
        staged = checked.staged[entity]
        quarantined = sum(row["entity"] == entity for row in checked.quarantined)
        deletes = sum(row["source_op"] == "d" for row in staged)
        gates.append(gate_quarantine_rate(entity, len(staged), quarantined, quality))
        gates.append(gate_delete_ratio(entity, deletes, len(staged), quality))
    return gates


def _alert_failed_gates(ctx: PipelineContext, batch_id: str, gates: list[GateResult]) -> None:
    for gate in gates:
        if not gate.passed:
            emit_alert(
                f"{gate.gate_id}_{gate.name.upper()}",
                f"batch {batch_id}: {gate.message}",
                severity="CRITICAL" if gate.action == "BLOCK" else "WARNING",
                context={
                    "batch_id": batch_id,
                    "entity": gate.entity,
                    "overridden": gate.overridden,
                },
                webhook_url=ctx.settings.alert_webhook_url,
            )


def validate(
    ctx: PipelineContext, batch_id: str, allowed_gates: frozenset[str] = frozenset()
) -> BatchRecord:
    """Sort raw events into staging and quarantine, then judge the batch as a whole."""
    apply_overrides([], allowed_gates)  # refuse a bad override before doing any work
    now = ctx.now_fn()
    with _step(ctx, "validate", batch_id, now):
        batch = ctx.store.get(batch_id)
        require_status(batch, [BatchStatus.EXTRACTED, BatchStatus.STAGED])
        rows = ctx.warehouse.query(select_batch_rows("raw_cdc_events"), {"batch_id": batch_id})
        checked = _check_events(ctx, batch, [RawEvent.from_row(row) for row in rows], now)
        # Written even if the batch is then blocked, so that the cause can be inspected.
        for entity, table in STAGING_TABLES.items():
            ctx.warehouse.replace_batch_rows(table, batch_id, checked.staged[entity])
        ctx.warehouse.replace_batch_rows("quarantine_events", batch_id, checked.quarantined)

        gates = apply_overrides(_batch_gates(ctx, checked), allowed_gates)
        failures = blocking_failures(gates)
        staged = [row for entity_rows in checked.staged.values() for row in entity_rows]
        error = "; ".join(f"{g.gate_id} {g.name}: {g.message}" for g in failures)
        ctx.store.update(
            batch_id,
            now=now,
            status=BatchStatus.BLOCKED if failures else BatchStatus.STAGED,
            events_skipped=checked.skipped,
            events_staged=len(staged),
            events_quarantined=len(checked.quarantined),
            max_source_ts=max((row["source_ts"] for row in staged), default=None),
            contract_versions=ctx.registry.active_versions(),
            gate_results=gates,
            error_message=error or None,
        )
        _log.info(
            "events validated",
            extra={
                "events_staged": len(staged),
                "events_quarantined": len(checked.quarantined),
                "events_skipped": checked.skipped,
            },
        )
        _alert_failed_gates(ctx, batch_id, gates)
    if failures:
        raise GateBlockedError(batch_id, failures)
    return ctx.store.get(batch_id)


def commit_offsets(ctx: PipelineContext, batch_id: str) -> BatchRecord:
    now = ctx.now_fn()
    batch = ctx.store.get(batch_id)
    require_status(batch, [BatchStatus.PUBLISHED, BatchStatus.COMMITTED])
    if batch.status is BatchStatus.COMMITTED:
        return batch
    with _step(ctx, "commit_offsets", batch_id, now):
        _commit(ctx, batch, now)
    return ctx.store.get(batch_id)
