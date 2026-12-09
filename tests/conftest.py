"""Shared fixtures."""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path

import pytest
from fakes import FakeEventSource, TickingClock

from cdc_pipeline.config import Settings, load_settings
from cdc_pipeline.contracts import ContractRegistry, load_registry
from cdc_pipeline.pipeline.steps import PipelineContext
from cdc_pipeline.warehouse.duckdb_adapter import DuckDBWarehouse

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def settings() -> Settings:
    """Defaults plus test passwords; never reads the real environment."""
    return load_settings(
        {"SOURCE_DB_PASSWORD": "test-source-pw", "DEBEZIUM_DB_PASSWORD": "test-dbz-pw"}
    )


@pytest.fixture
def clock() -> Callable[[], datetime]:
    return lambda: datetime(2026, 12, 9, 10, 15, 0, tzinfo=UTC)


@pytest.fixture(scope="session")
def registry() -> ContractRegistry:
    """The real contracts of the project."""
    return load_registry(ROOT / "contracts")


@pytest.fixture
def duckdb_wh() -> Iterator[DuckDBWarehouse]:
    """An empty in-memory warehouse with every table."""
    with DuckDBWarehouse(":memory:") as warehouse:
        warehouse.create_tables()
        yield warehouse


@pytest.fixture
def ctx(
    settings: Settings,
    duckdb_wh: DuckDBWarehouse,
    registry: ContractRegistry,
    clock: Callable[[], datetime],
) -> PipelineContext:
    """A pipeline on an in-memory warehouse and an empty fake Kafka (3 topics x 2 partitions)."""
    source = FakeEventSource({(topic, p): [] for topic in settings.topics for p in range(2)})
    return PipelineContext(settings, duckdb_wh, registry, source, clock)


@pytest.fixture
def live_ctx(ctx: PipelineContext) -> PipelineContext:
    """`ctx` with a clock that moves (from 12:00, after every event of the scenarios)."""
    ctx.now_fn = TickingClock(start=datetime(2026, 12, 9, 12, 0, 0, tzinfo=UTC))
    return ctx


@pytest.fixture(autouse=True)
def _restore_logging() -> Iterator[None]:
    """configure_logging binds a handler to the captured stderr of one test; undo it after."""
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level
    yield
    root.handlers[:] = handlers
    root.setLevel(level)
