"""Pick the warehouse backend from settings (docs/INTERFACES.md §4.20)."""

from __future__ import annotations

from cdc_pipeline.config import Settings
from cdc_pipeline.errors import ConfigError
from cdc_pipeline.warehouse.base import WarehouseAdapter
from cdc_pipeline.warehouse.duckdb_adapter import DuckDBWarehouse


def make_warehouse(settings: Settings, read_only: bool = False) -> WarehouseAdapter:
    if settings.warehouse_backend == "duckdb":
        return DuckDBWarehouse(settings.duckdb_path, read_only=read_only)
    raise ConfigError("bigquery adapter arrives in Phase 11")
