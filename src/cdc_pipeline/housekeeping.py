"""Routine cleanup (docs/DESIGN.md §5.1)."""

from __future__ import annotations

from datetime import datetime, timedelta

from cdc_pipeline.warehouse.base import WarehouseAdapter
from cdc_pipeline.warehouse.schema import STAGING_TABLES
from cdc_pipeline.warehouse.sql_templates import PURGE_STAGING_TEMPLATE


def purge_staging(wh: WarehouseAdapter, now: datetime, retention_days: int) -> dict[str, int]:
    """Delete staging rows older than the retention whose batch is over; returns rows per table.

    Raw events and quarantine are kept: the first is the audit trail, the second awaits a human.
    """
    cutoff = now - timedelta(days=retention_days)
    deleted = {}
    for table in STAGING_TABLES.values():
        sql = PURGE_STAGING_TEMPLATE.replace("{stg_table}", f"{{{table}}}")
        deleted[table] = wh.execute(sql, {"cutoff": cutoff})
    return deleted
