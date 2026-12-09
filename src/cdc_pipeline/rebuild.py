"""Rebuild the dimensions and the fact from the raw events (docs/DESIGN.md §14.4).

Raw events are kept for good and the transforms are deterministic, so replaying every committed
batch in order gives back the tables the incremental run built.
"""

from __future__ import annotations

from typing import Any

from cdc_pipeline.errors import BatchStateError
from cdc_pipeline.logging_setup import get_logger, log_context
from cdc_pipeline.marts import build_marts
from cdc_pipeline.pipeline.state import IN_FLIGHT_STATUSES
from cdc_pipeline.pipeline.steps import PipelineContext, _check_events
from cdc_pipeline.quality.audits import invariant_checks
from cdc_pipeline.transform.facts import compute_fact_order_changes
from cdc_pipeline.transform.scd2 import (
    DimSpec,
    apply_changes_in_memory,
    compute_scd2_changes,
    dim_spec_for,
)
from cdc_pipeline.types import (
    BatchRecord,
    BatchStatus,
    ChangeCounters,
    ChangeSet,
    Entity,
    RawEvent,
    Row,
)
from cdc_pipeline.warehouse.sql_templates import (
    RESOLVE_CUSTOMER_SK,
    RESOLVE_PRODUCT_SK,
    select_batch_rows,
)

_log = get_logger(__name__)
_DIMENSIONS: tuple[Entity, ...] = ("customers", "products")
_BUSY = IN_FLIGHT_STATUSES | {BatchStatus.PUBLISHED}


class _State:
    """What the warehouse would hold after the batches replayed so far."""

    def __init__(self, specs: dict[Entity, DimSpec]) -> None:
        self.specs = specs
        self.dims: dict[Entity, dict[int, list[dict[str, Any]]]] = {e: {} for e in _DIMENSIONS}
        self.orders: dict[int, dict[str, Any]] = {}
        self.counters = ChangeCounters()

    def apply(self, batch: BatchRecord, staged: dict[Entity, list[Row]]) -> None:
        assert batch.published_at is not None  # a COMMITTED batch was published
        loaded_at = batch.published_at
        for entity in _DIMENSIONS:
            spec, state = self.specs[entity], self.dims[entity]
            rows = staged[entity]
            current = [
                version
                for key in {row[spec.natural_key] for row in rows}
                for version in state.get(key, [])
                if version["is_current"]
            ]
            changes, counters = compute_scd2_changes(spec, rows, current, batch.batch_id, loaded_at)
            apply_changes_in_memory(state, changes, spec.natural_key)
            self.counters += counters
        rows = staged["orders"]
        existing = [self.orders[r["order_id"]] for r in rows if r["order_id"] in self.orders]
        changes, counters = compute_fact_order_changes(rows, existing, batch.batch_id, loaded_at)
        self.orders.update((row["order_id"], dict(row)) for row in changes.rows)
        self.counters += counters

    def change_sets(self) -> list[ChangeSet]:
        sets = []
        for entity in _DIMENSIONS:
            spec = self.specs[entity]
            versions = sorted(
                (v for group in self.dims[entity].values() for v in group),
                key=lambda v: (v[spec.natural_key], v["valid_from"], v["source_lsn"]),
            )
            sets.append(ChangeSet(spec.table, spec.sk_column, tuple(versions), mode="replace"))
        facts = tuple(self.orders[key] for key in sorted(self.orders))
        sets.append(ChangeSet("fact_orders", "order_id", facts, mode="replace"))
        return sets


def rebuild_history(ctx: PipelineContext) -> ChangeCounters:
    """Replace both dimensions and the fact with what the committed batches add up to.

    Refuses while a batch is in flight: pause the DAGs first. Batches that were blocked,
    abandoned or empty added nothing and are left out. Returns the summed change counters.
    """
    busy = ctx.store.list_by_status(_BUSY)
    if busy:
        ids = ", ".join(f"{b.batch_id} ({b.status.value})" for b in busy)
        raise BatchStateError(f"cannot rebuild while a batch is in flight: {ids}")
    batches = sorted(ctx.store.list_by_status([BatchStatus.COMMITTED]), key=lambda b: b.batch_id)
    if not batches:
        _log.info("nothing to rebuild: no committed batch")
        return ChangeCounters()

    state = _State({e: dim_spec_for(ctx.registry.active(e)) for e in _DIMENSIONS})
    for batch in batches:
        with log_context(batch_id=batch.batch_id, step="rebuild"):
            raw = ctx.warehouse.query(
                select_batch_rows("raw_cdc_events"), {"batch_id": batch.batch_id}
            )
            events = [RawEvent.from_row(row) for row in raw]
            # Same checks, same reference time (the batch's start) as when it ran the first time.
            checked = _check_events(ctx, batch, events, ctx.now_fn())
            state.apply(batch, checked.staged)

    # The checks of publish, without P0: no batch is being marked.
    checks = [c for c in invariant_checks() if not c.check_id.startswith("P0")]
    ctx.warehouse.publish(
        state.change_sets(), [RESOLVE_CUSTOMER_SK, RESOLVE_PRODUCT_SK], checks, {}
    )
    rows = build_marts(ctx.warehouse, ctx.now_fn(), batches[-1].batch_id)
    _log.info(
        "history rebuilt",
        extra={"batches": len(batches), "mart_rows": rows, **state.counters.to_dict()},
    )
    return state.counters
