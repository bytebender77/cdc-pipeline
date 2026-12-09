"""Slowly changing dimension, type 2: one row per version of a customer or product.

The algorithm is docs/DESIGN.md §9.1. Events are ordered by their source LSN, so a duplicate
or a re-sent event can never rewrite history.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from cdc_pipeline.contracts.models import Contract
from cdc_pipeline.errors import ContractError
from cdc_pipeline.timeutil import EPOCH_START, OPEN_END
from cdc_pipeline.transform.hashing import row_hash, surrogate_key
from cdc_pipeline.types import ChangeCounters, ChangeSet, Entity
from cdc_pipeline.warehouse.schema import TABLES

_DIMENSIONS = {
    "customers": ("dim_customer_scd2", "customer_sk"),
    "products": ("dim_product_scd2", "product_sk"),
}


@dataclass(frozen=True)
class DimSpec:
    entity: Entity
    table: str
    sk_column: str
    natural_key: str
    tracked_columns: tuple[str, ...]  # a change in one of these makes a new version


def dim_spec_for(contract: Contract) -> DimSpec:
    if contract.scd2 is None or contract.entity not in _DIMENSIONS:
        raise ContractError(f"{contract.entity} has no slowly changing dimension")
    table, sk_column = _DIMENSIONS[contract.entity]
    return DimSpec(
        entity=contract.entity,
        table=table,
        sk_column=sk_column,
        natural_key=contract.primary_key,
        tracked_columns=contract.scd2.tracked_columns,
    )


def _closed(version: Mapping[str, Any], valid_to: datetime, batch_id: str) -> dict[str, Any]:
    return {**version, "valid_to": valid_to, "is_current": False, "closed_batch_id": batch_id}


def _new_version(
    spec: DimSpec,
    event: Mapping[str, Any],
    valid_from: datetime,
    batch_id: str,
    loaded_at: datetime,
    row_hash_value: str,
) -> dict[str, Any]:
    key = event[spec.natural_key]
    row: dict[str, Any] = dict.fromkeys(TABLES[spec.table].column_names)
    row.update((name, event[name]) for name in spec.tracked_columns)
    row.update(
        {
            spec.sk_column: surrogate_key(spec.entity, key, event["source_lsn"]),
            spec.natural_key: key,
            "source_updated_at": event["updated_at"],
            "valid_from": valid_from,
            "valid_to": OPEN_END,
            "is_current": True,
            "is_deleted": False,
            "row_hash": row_hash_value,
            "source_lsn": event["source_lsn"],
            "source_op": event["source_op"],
            "created_batch_id": batch_id,
            "closed_batch_id": None,
            "loaded_at": loaded_at,
        }
    )
    return row


def _deletion_version(
    spec: DimSpec,
    event: Mapping[str, Any],
    current: Mapping[str, Any],
    valid_from: datetime,
    batch_id: str,
    loaded_at: datetime,
) -> dict[str, Any]:
    """The last known values, marked deleted: a delete event carries only the key."""
    return {
        **current,
        spec.sk_column: surrogate_key(spec.entity, event[spec.natural_key], event["source_lsn"]),
        "valid_from": valid_from,
        "valid_to": OPEN_END,
        "is_current": True,
        "is_deleted": True,
        "source_lsn": event["source_lsn"],
        "source_op": "d",
        "created_batch_id": batch_id,
        "closed_batch_id": None,
        "loaded_at": loaded_at,
    }


def compute_scd2_changes(
    spec: DimSpec,
    staged: Sequence[Mapping[str, Any]],
    current: Sequence[Mapping[str, Any]],
    batch_id: str,
    loaded_at: datetime,
) -> tuple[ChangeSet, ChangeCounters]:
    """The rows to upsert for one batch: closed old versions, and new ones in their final state.

    `staged` are the batch's stg rows, `current` the dimension's current rows for those keys.
    """
    current_by_key = {row[spec.natural_key]: row for row in current}
    events_by_key: dict[int, list[Mapping[str, Any]]] = defaultdict(list)
    for event in staged:
        events_by_key[event[spec.natural_key]].append(event)

    rows: list[dict[str, Any]] = []
    applied = stale = no_change = unknown_delete = 0
    for key in sorted(events_by_key):
        cur = current_by_key.get(key)
        touched: dict[int, dict[str, Any]] = {}  # sk -> row; a repeated sk keeps its place
        for event in sorted(events_by_key[key], key=lambda e: (e["source_lsn"], e["kafka_offset"])):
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
                valid_from = max(event["event_ts"], cur["valid_from"])
                touched[cur[spec.sk_column]] = _closed(cur, valid_from, batch_id)
                cur = _deletion_version(spec, event, cur, valid_from, batch_id, loaded_at)
            else:
                digest = row_hash(event, spec.tracked_columns)
                if cur is not None and not cur["is_deleted"] and cur["row_hash"] == digest:
                    no_change += 1  # e.g. only updated_at changed
                    continue
                if cur is None:
                    # We do not know when a snapshot row's state began: valid since forever.
                    valid_from = EPOCH_START if event["source_op"] == "r" else event["event_ts"]
                else:
                    valid_from = max(event["event_ts"], cur["valid_from"])
                    touched[cur[spec.sk_column]] = _closed(cur, valid_from, batch_id)
                cur = _new_version(spec, event, valid_from, batch_id, loaded_at, digest)
            touched[cur[spec.sk_column]] = cur
            applied += 1
        rows.extend(touched.values())
    counters = ChangeCounters(applied, stale, no_change, unknown_delete)
    return ChangeSet(spec.table, spec.sk_column, tuple(rows)), counters


def apply_changes_in_memory(
    state: dict[int, list[dict[str, Any]]], changes: ChangeSet, natural_key: str
) -> None:
    """What publish does in the warehouse, on a dict of natural key -> versions (for rebuilds)."""
    for row in changes.rows:
        versions = state.setdefault(row[natural_key], [])
        for index, version in enumerate(versions):
            if version[changes.key_column] == row[changes.key_column]:
                versions[index] = dict(row)
                break
        else:
            versions.append(dict(row))
