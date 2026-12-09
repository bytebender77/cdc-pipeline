"""Pick the warehouse backend from settings (docs/INTERFACES.md §4.20)."""

from __future__ import annotations

from cdc_pipeline.config import Settings
from cdc_pipeline.errors import ConfigError
from cdc_pipeline.warehouse.base import WarehouseAdapter
from cdc_pipeline.warehouse.duckdb_adapter import DuckDBWarehouse


def make_warehouse(settings: Settings, read_only: bool = False) -> WarehouseAdapter:
    if settings.warehouse_backend == "duckdb":
        return DuckDBWarehouse(settings.duckdb_path, read_only=read_only)
    if settings.warehouse_backend == "bigquery":
        if settings.bq_project is None:
            raise ConfigError("BQ_PROJECT is required when WAREHOUSE_BACKEND=bigquery")
        # Imported here so a DuckDB-only run never loads the Google client.
        from cdc_pipeline.warehouse.bigquery_adapter import BigQueryWarehouse

        return BigQueryWarehouse(settings.bq_project, settings.bq_dataset, settings.bq_location)
    raise ConfigError(f"unknown warehouse backend: {settings.warehouse_backend!r}")
