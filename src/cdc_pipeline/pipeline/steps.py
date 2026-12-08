"""The batch steps (DESIGN §12). Validate, audit and publish arrive in later phases.

Every step can be run again after a failure: it overwrites its own batch's rows, and an
unexpected error leaves the status where it was.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime

from cdc_pipeline.batch_ids import new_batch_id
from cdc_pipeline.config import Settings
from cdc_pipeline.contracts.loader import ContractRegistry
from cdc_pipeline.errors import ConfigError
from cdc_pipeline.kafka_io import EventSource
from cdc_pipeline.logging_setup import get_logger, log_context
from cdc_pipeline.pipeline.batch_store import BatchStore
from cdc_pipeline.pipeline.state import IN_FLIGHT_STATUSES, require_status
from cdc_pipeline.timeutil import utc_now
from cdc_pipeline.types import BatchRecord, BatchStatus
from cdc_pipeline.warehouse.base import WarehouseAdapter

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


def commit_offsets(ctx: PipelineContext, batch_id: str) -> BatchRecord:
    now = ctx.now_fn()
    batch = ctx.store.get(batch_id)
    require_status(batch, [BatchStatus.PUBLISHED, BatchStatus.COMMITTED])
    if batch.status is BatchStatus.COMMITTED:
        return batch
    with _step(ctx, "commit_offsets", batch_id, now):
        _commit(ctx, batch, now)
    return ctx.store.get(batch_id)
