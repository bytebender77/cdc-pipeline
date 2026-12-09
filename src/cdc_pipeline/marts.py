"""The revenue mart, rebuilt from the fact and dimension tables (docs/DESIGN.md §10.3)."""

from __future__ import annotations

from datetime import datetime

from cdc_pipeline.warehouse.base import WarehouseAdapter
from cdc_pipeline.warehouse.sql_templates import MART_REVENUE_SELECT


def build_marts(wh: WarehouseAdapter, now: datetime, batch_id: str) -> int:
    """Replace the whole mart in one transaction; returns the number of rows it now has."""
    params = {"built_at": now, "batch_id": batch_id}
    return wh.replace_table("mart_revenue_by_tier_daily", MART_REVENUE_SELECT, params)
