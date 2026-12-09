"""Compare the source database with the warehouse (docs/DESIGN.md §14.3).

After a failure and its recovery this is the proof of "no loss, no duplication": every row the
source holds is in the warehouse, no other row is, and the tracked attributes agree.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from psycopg import sql

from cdc_pipeline.contracts.loader import ContractRegistry
from cdc_pipeline.contracts.models import Contract
from cdc_pipeline.transform.hashing import row_hash
from cdc_pipeline.transform.scd2 import dim_spec_for
from cdc_pipeline.types import Entity
from cdc_pipeline.warehouse.base import WarehouseAdapter

if TYPE_CHECKING:
    import psycopg

_REPORTED_KEYS = 20
_CENT = Decimal("0.01")
_ORDER_COLUMNS = ("customer_id", "product_id", "quantity", "status")


@dataclass(frozen=True)
class ReconcileResult:
    entity: Entity
    source_rows: int
    warehouse_rows: int
    missing_in_warehouse: tuple[int, ...]  # first 20 keys
    extra_in_warehouse: tuple[int, ...]
    mismatched: tuple[int, ...]
    excluded_pending_quarantine: int

    @property
    def ok(self) -> bool:
        return not (self.missing_in_warehouse or self.extra_in_warehouse or self.mismatched)

    def to_dict(self) -> dict[str, Any]:
        return {
            "entity": self.entity,
            "ok": self.ok,
            "source_rows": self.source_rows,
            "warehouse_rows": self.warehouse_rows,
            "missing_in_warehouse": list(self.missing_in_warehouse),
            "extra_in_warehouse": list(self.extra_in_warehouse),
            "mismatched": list(self.mismatched),
            "excluded_pending_quarantine": self.excluded_pending_quarantine,
        }


def compare_rows(
    entity: Entity,
    source_rows: Mapping[int, Mapping[str, Any]],
    warehouse_rows: Mapping[int, Mapping[str, Any]],
    pending_keys: set[int],
    columns: Sequence[str],
) -> ReconcileResult:
    """Rows are keyed by natural key. A key in `pending_keys` is skipped and counted."""
    keys = source_rows.keys() | warehouse_rows.keys()
    pending = keys & pending_keys
    compared = keys - pending
    missing = sorted(k for k in compared if k not in warehouse_rows)
    extra = sorted(k for k in compared if k not in source_rows)
    mismatched = sorted(
        k
        for k in compared
        if k in source_rows
        and k in warehouse_rows
        and row_hash(source_rows[k], columns) != row_hash(warehouse_rows[k], columns)
    )
    return ReconcileResult(
        entity=entity,
        source_rows=len(source_rows),
        warehouse_rows=len(warehouse_rows),
        missing_in_warehouse=tuple(missing[:_REPORTED_KEYS]),
        extra_in_warehouse=tuple(extra[:_REPORTED_KEYS]),
        mismatched=tuple(mismatched[:_REPORTED_KEYS]),
        excluded_pending_quarantine=len(pending),
    )


def _from_source(value: Any, column_type: str) -> Any:
    """A value as the contract types it, so that it hashes like the staged one."""
    if value is None:
        return None
    if column_type == "decimal":
        return Decimal(value).quantize(_CENT)
    if column_type == "timestamp" and isinstance(value, datetime):
        return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)
    return value


def _source_rows(
    conn: psycopg.Connection[Any], contract: Contract, columns: Sequence[str]
) -> dict[int, dict[str, Any]]:
    key = contract.primary_key
    selected = [key, *(c for c in columns if c != key)]
    schema, _, table = contract.source_table.rpartition(".")
    table_name = sql.Identifier(schema, table) if schema else sql.Identifier(table)
    query = sql.SQL("SELECT {cols} FROM {table}").format(
        cols=sql.SQL(", ").join(sql.Identifier(c) for c in selected), table=table_name
    )
    rows = conn.execute(query).fetchall()
    return {
        row[0]: {
            name: _from_source(value, contract.column(name).type)
            for name, value in zip(selected, row, strict=True)
        }
        for row in rows
    }


def _pending_keys(wh: WarehouseAdapter, entity: Entity, table: str, key: str) -> set[int]:
    """Keys whose newest quarantined event is newer than what the warehouse holds for them."""
    quarantined = wh.query(
        "SELECT primary_key_value AS k, MAX(source_lsn) AS lsn FROM {quarantine_events} "
        "WHERE entity = @entity AND source_lsn IS NOT NULL AND primary_key_value IS NOT NULL "
        "GROUP BY primary_key_value",
        {"entity": entity},
    )
    held = {
        row["k"]: row["lsn"]
        for row in wh.query(
            f"SELECT {key} AS k, MAX(source_lsn) AS lsn FROM {{{table}}} GROUP BY {key}"
        )
    }
    pending: set[int] = set()
    for row in quarantined:
        try:
            natural_key = int(row["k"])
        except ValueError:
            continue
        if row["lsn"] > held.get(natural_key, -1):
            pending.add(natural_key)
    return pending


def reconcile_entity(
    source_conn: psycopg.Connection[Any],
    wh: WarehouseAdapter,
    registry: ContractRegistry,
    entity: Entity,
) -> ReconcileResult:
    """Source rows against the current, not deleted, rows of the dimension or the fact."""
    contract = registry.active(entity)
    key = contract.primary_key
    columns: tuple[str, ...]
    if entity == "orders":
        table, columns = "fact_orders", _ORDER_COLUMNS
        where = "NOT is_deleted"
    else:
        spec = dim_spec_for(contract)
        table, columns = spec.table, spec.tracked_columns
        where = "is_current AND NOT is_deleted"
    source = _source_rows(source_conn, contract, columns)
    found = wh.query(f"SELECT * FROM {{{table}}} WHERE {where}")
    warehouse = {row[key]: row for row in found}
    pending = _pending_keys(wh, entity, table, key)
    return compare_rows(entity, source, warehouse, pending, columns)
