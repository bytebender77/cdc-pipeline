"""Checks that need the warehouse: the audits of a staged batch, and the invariants that
publish verifies inside its transaction (docs/DESIGN.md §8.3)."""

from __future__ import annotations

from collections.abc import Iterable

from cdc_pipeline.types import BatchRecord, Entity, GateResult, InvariantCheck
from cdc_pipeline.warehouse.base import WarehouseAdapter
from cdc_pipeline.warehouse.sql_templates import (
    AUDIT_DUPLICATE_OFFSETS,
    AUDIT_ORPHAN_ORDERS,
    AUDIT_RECONCILIATION,
)


def _violations(wh: WarehouseAdapter, sql: str, batch_id: str) -> int:
    [row] = wh.query(sql, {"batch_id": batch_id})
    return int(row["violations"])


def audit_reconciliation(wh: WarehouseAdapter, batch: BatchRecord) -> GateResult:
    """G11: every raw event is accounted for, and the tables agree with the batch's counters."""
    [found] = wh.query(AUDIT_RECONCILIATION, {"batch_id": batch.batch_id})
    expected = {
        "raw_cdc_events": batch.events_total,
        "staging": batch.events_staged,
        "quarantine_events": batch.events_quarantined,
    }
    actual = {
        "raw_cdc_events": found["raw_count"],
        "staging": found["staged_count"],
        "quarantine_events": found["quarantined_count"],
    }
    problems = [
        f"{name} has {actual[name]} rows, the batch recorded {expected[name]}"
        for name in expected
        if actual[name] != expected[name]
    ]
    parts = (batch.events_skipped, batch.events_staged, batch.events_quarantined)
    if None in parts or batch.events_total != sum(part or 0 for part in parts):
        problems.append("skipped + staged + quarantined does not add up to the events read")
    return GateResult(
        "G11",
        "reconciliation",
        "BLOCK",
        not problems,
        None,
        float(len(problems)),
        0.0,
        "; ".join(problems) or "every event is accounted for",
    )


def audit_staging_uniqueness(wh: WarehouseAdapter, batch_id: str) -> GateResult:
    """G12: no Kafka position appears twice across staging and quarantine."""
    count = _violations(wh, AUDIT_DUPLICATE_OFFSETS, batch_id)
    message = f"{count} Kafka position(s) appear more than once" if count else "no duplicates"
    return GateResult(
        "G12", "staging_uniqueness", "BLOCK", count == 0, None, float(count), 0.0, message
    )


def audit_orphan_orders(wh: WarehouseAdapter, batch_id: str) -> GateResult:
    """G13: orders whose customer or product is not known yet. Normal; it heals when it arrives."""
    count = _violations(wh, AUDIT_ORPHAN_ORDERS, batch_id)
    message = (
        f"{count} order event(s) refer to a customer or product not loaded yet"
        if count
        else ("every order refers to a known customer and product")
    )
    return GateResult(
        "G13", "orphan_orders", "ALERT", count == 0, "orders", float(count), 0.0, message
    )


# check id -> (gate id, name, entity, what it checks)
_INVARIANTS: dict[str, tuple[str, str, Entity | None, str]] = {
    "P0_batch_marked": ("P0", "batch_marked", None, "the batch is marked PUBLISHED"),
    "P1_customer": ("P1", "one_current_version", "customers", "one current version per key"),
    "P1_product": ("P1", "one_current_version", "products", "one current version per key"),
    "P2_customer": ("P2", "contiguous_intervals", "customers", "versions follow each other"),
    "P2_product": ("P2", "contiguous_intervals", "products", "versions follow each other"),
    "P3_customer": ("P3", "unique_keys", "customers", "every surrogate key is unique"),
    "P3_product": ("P3", "unique_keys", "products", "every surrogate key is unique"),
    "P3_orders": ("P3", "unique_keys", "orders", "every order_id is unique"),
}


def _count_one_current(table: str, key: str) -> str:
    return f"""
SELECT COUNT(*) AS violations FROM (
  SELECT {key} FROM {{{table}}}
  GROUP BY {key}
  HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1
) AS x"""


def _contiguous(table: str, key: str) -> str:
    return f"""
SELECT COUNT(*) AS violations FROM (
  SELECT valid_from, valid_to, is_current,
         LEAD(valid_from) OVER (PARTITION BY {key} ORDER BY valid_from, source_lsn) AS next_from
  FROM {{{table}}}
) AS x
WHERE valid_from > valid_to
   OR (next_from IS NULL AND (valid_to <> TIMESTAMP '9999-12-31 00:00:00' OR NOT is_current))
   OR (next_from IS NOT NULL AND (valid_to <> next_from OR is_current))"""


def _unique(table: str, key: str) -> str:
    return f"""
SELECT COUNT(*) AS violations FROM (
  SELECT {key} FROM {{{table}}} GROUP BY {key} HAVING COUNT(*) > 1
) AS x"""


def invariant_checks() -> list[InvariantCheck]:
    """What publish verifies before it commits. They scan whole tables, which is cheap here."""
    sql = {
        "P0_batch_marked": (
            "SELECT COUNT(*) AS violations FROM {batch_metadata} "
            "WHERE batch_id = @batch_id AND status <> 'PUBLISHED'"
        ),
        "P1_customer": _count_one_current("dim_customer_scd2", "customer_id"),
        "P1_product": _count_one_current("dim_product_scd2", "product_id"),
        "P2_customer": _contiguous("dim_customer_scd2", "customer_id"),
        "P2_product": _contiguous("dim_product_scd2", "product_id"),
        "P3_customer": _unique("dim_customer_scd2", "customer_sk"),
        "P3_product": _unique("dim_product_scd2", "product_sk"),
        "P3_orders": _unique("fact_orders", "order_id"),
    }
    return [InvariantCheck(check_id, _INVARIANTS[check_id][3], sql[check_id]) for check_id in sql]


def invariant_failures(check_ids: Iterable[str]) -> list[GateResult]:
    """The failed invariants of a rolled-back publish, as gate results for the batch record."""
    results = []
    for check_id in check_ids:
        gate_id, name, entity, description = _INVARIANTS[check_id]
        message = f"{check_id}: expected {description}"
        results.append(GateResult(gate_id, name, "BLOCK", False, entity, None, 0.0, message))
    return results
