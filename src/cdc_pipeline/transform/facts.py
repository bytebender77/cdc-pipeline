"""The orders fact table, one row per order (docs/DESIGN.md §10.1).

Customer and product keys are not set here: publish resolves them against the dimensions
as they were when the order was placed (§10.2).
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

from cdc_pipeline.types import ChangeCounters, ChangeSet
from cdc_pipeline.warehouse.schema import TABLES

_TRACKED = ("customer_id", "product_id", "quantity", "status")


def _stamp(
    row: dict[str, Any], event: Mapping[str, Any], batch_id: str, loaded_at: datetime
) -> Any:
    row.update(
        source_lsn=event["source_lsn"],
        source_op=event["source_op"],
        batch_id=batch_id,
        loaded_at=loaded_at,
    )
    return row


def _new_order(event: Mapping[str, Any]) -> dict[str, Any]:
    row: dict[str, Any] = dict.fromkeys(TABLES["fact_orders"].column_names)
    row.update((name, event[name]) for name in ("order_id", *_TRACKED))
    row.update(order_placed_at=event["event_ts"], order_updated_at=event["event_ts"])
    row["is_deleted"] = False
    return row


def _changed_order(cur: Mapping[str, Any], event: Mapping[str, Any]) -> dict[str, Any]:
    row = {name: event[name] for name in _TRACKED}
    row.update(order_updated_at=event["event_ts"], is_deleted=False)
    if event["customer_id"] != cur["customer_id"]:
        row["customer_sk"] = None
    if event["product_id"] != cur["product_id"]:
        row.update(product_sk=None, unit_price=None)
    merged = {**cur, **row}
    price = merged["unit_price"]
    merged["order_amount"] = None if price is None else merged["quantity"] * price
    return merged


def compute_fact_order_changes(
    staged: Sequence[Mapping[str, Any]],
    existing: Sequence[Mapping[str, Any]],
    batch_id: str,
    loaded_at: datetime,
) -> tuple[ChangeSet, ChangeCounters]:
    """The fact rows to upsert for one batch, in their final state.

    `staged` are the batch's stg_orders rows, `existing` the fact rows of those orders.
    """
    existing_by_id = {row["order_id"]: row for row in existing}
    events_by_id: dict[int, list[Mapping[str, Any]]] = defaultdict(list)
    for event in staged:
        events_by_id[event["order_id"]].append(event)

    rows: list[dict[str, Any]] = []
    applied = stale = no_change = unknown_delete = 0
    for order_id in sorted(events_by_id):
        original = cur = existing_by_id.get(order_id)
        for event in sorted(
            events_by_id[order_id], key=lambda e: (e["source_lsn"], e["kafka_offset"])
        ):
            if cur is not None and event["source_lsn"] <= cur["source_lsn"]:
                stale += 1
                continue
            if event["source_op"] == "d":
                if cur is None:
                    unknown_delete += 1
                    continue
                if cur["is_deleted"]:
                    no_change += 1
                    continue
                row = {**cur, "is_deleted": True, "order_updated_at": event["event_ts"]}
            elif cur is None:
                row = _new_order(event)
            elif not cur["is_deleted"] and all(event[n] == cur[n] for n in _TRACKED):
                no_change += 1
                continue
            else:
                row = _changed_order(cur, event)
            cur = _stamp(row, event, batch_id, loaded_at)
            applied += 1
        if cur is not original and cur is not None:
            rows.append(dict(cur))
    counters = ChangeCounters(applied, stale, no_change, unknown_delete)
    return ChangeSet("fact_orders", "order_id", tuple(rows)), counters
