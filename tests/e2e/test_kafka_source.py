"""`KafkaEventSource` against the running stack (`make up`, then `make test-e2e`).

Each test uses its own consumer group, so the loader's real offsets are never moved. They
expect nothing else to be writing to the source meanwhile.
"""

from __future__ import annotations

import os
import random
import time
import uuid
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path

import psycopg
import pytest

from cdc_pipeline.config import Settings, load_settings
from cdc_pipeline.connector import (
    ConnectClient,
    is_running,
    register_connector,
    render_connector_config,
)
from cdc_pipeline.contracts import load_registry
from cdc_pipeline.errors import ExtractTimeoutError, KafkaIOError
from cdc_pipeline.generator.seed import seed_database
from cdc_pipeline.kafka_io import KafkaEventSource, make_event_source
from cdc_pipeline.pipeline.steps import PipelineContext, commit_offsets, extract, start_batch
from cdc_pipeline.types import BatchStatus, OffsetRange
from cdc_pipeline.warehouse.duckdb_adapter import DuckDBWarehouse

pytestmark = pytest.mark.e2e

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="module")
def live() -> Settings:
    """The real settings, once all three topics exist and have messages."""
    settings = load_settings()
    with psycopg.connect(settings.source_dsn(), autocommit=True, connect_timeout=5) as conn:
        found = conn.execute("SELECT count(*) FROM customers").fetchone()
        if found is not None and found[0] == 0:
            seed_database(conn, 5, 3, 5, random.Random(42))
    config = render_connector_config(ROOT / "debezium" / "postgres-connector.json", os.environ)
    client = ConnectClient(settings.connect_url)
    assert is_running(register_connector(client, settings.connector_name, config))
    source = make_event_source(replace(settings, kafka_consumer_group=_group()))
    deadline = time.monotonic() + 60
    try:
        while True:
            try:
                ranges = source.plan_offsets(settings.topics, 1)
                if {r.topic for r in ranges if r.count} == set(settings.topics):
                    return settings
            except KafkaIOError:
                pass  # a topic is not there yet
            assert time.monotonic() < deadline, "the topics did not fill up"
            time.sleep(1)
    finally:
        source.close()


def _group() -> str:
    return f"e2e-{uuid.uuid4().hex}"


@pytest.fixture
def kafka(live: Settings) -> Iterator[KafkaEventSource]:
    source = make_event_source(replace(live, kafka_consumer_group=_group()))
    yield source
    source.close()


def offsets_of(ranges: list[OffsetRange]) -> list[tuple[str, int, int]]:
    return [(r.topic, r.partition, o) for r in ranges for o in range(r.start_offset, r.end_offset)]


def test_plan_read_commit_lag(live: Settings, kafka: KafkaEventSource) -> None:
    ranges = kafka.plan_offsets(live.topics, 1_000_000)
    assert {r.topic for r in ranges} == set(live.topics)

    events = kafka.read_range(ranges, "b_20261209T101500_3fa9c2", 60)
    assert len(events) == sum(r.count for r in ranges) > 0
    assert [(e.kafka_topic, e.kafka_partition, e.kafka_offset) for e in events] == sorted(
        offsets_of(ranges)
    )
    assert all(e.message_key and e.kafka_timestamp for e in events)

    assert all(
        p.committed_offset is None for p in kafka.lag(live.topics)
    )  # reading commits nothing
    kafka.commit(ranges)
    kafka.commit(ranges)  # again is harmless
    committed = {(p.topic, p.partition): p.committed_offset for p in kafka.lag(live.topics)}
    assert committed == {(r.topic, r.partition): r.end_offset for r in ranges}
    assert all(p.lag == 0 for p in kafka.lag(live.topics))
    assert all(r.count == 0 for r in kafka.plan_offsets(live.topics, 1_000_000))


def test_ranges_are_bounded_and_resume(live: Settings, kafka: KafkaEventSource) -> None:
    first = kafka.plan_offsets(live.topics, 2)
    assert max(r.count for r in first) <= 2
    assert len(kafka.read_range(first, "b_20261209T101500_3fa9c2", 60)) == sum(
        r.count for r in first
    )
    kafka.commit(first)
    second = kafka.plan_offsets(live.topics, 2)
    assert [r.start_offset for r in second] == [r.end_offset for r in first]
    kafka.commit([replace(r, end_offset=r.start_offset) for r in first])  # never moves back
    assert [r.start_offset for r in kafka.plan_offsets(live.topics, 2)] == [
        r.end_offset for r in first
    ]


def test_a_range_that_never_arrives_times_out(live: Settings, kafka: KafkaEventSource) -> None:
    real = next(r for r in kafka.plan_offsets(live.topics, 1_000_000) if r.count)
    with pytest.raises(ExtractTimeoutError):
        kafka.read_range([replace(real, end_offset=real.end_offset + 5)], "b", 3)


def test_a_missing_topic_is_an_error(live: Settings, kafka: KafkaEventSource) -> None:
    name = f"cdc.public.missing_{uuid.uuid4().hex}"
    for _ in range(2):  # the second try shows that asking did not create it
        with pytest.raises(KafkaIOError, match="not found"):
            kafka.plan_offsets([name], 10)


def test_steps_with_real_kafka(live: Settings) -> None:
    settings = replace(live, kafka_consumer_group=_group())
    source = make_event_source(settings)
    with DuckDBWarehouse(":memory:") as warehouse:
        warehouse.create_tables()
        ctx = PipelineContext(settings, warehouse, load_registry(ROOT / "contracts"), source)
        batch = start_batch(ctx, "e2e")
        total = sum(r.count for r in batch.offset_ranges)
        assert extract(ctx, batch.batch_id).events_total == total
        [stored] = warehouse.query("SELECT COUNT(*) AS n FROM {raw_cdc_events}")
        assert stored["n"] == total > 0
        for status in (BatchStatus.STAGED, BatchStatus.AUDITED, BatchStatus.PUBLISHED):
            ctx.store.update(batch.batch_id, now=ctx.now_fn(), status=status)
        assert commit_offsets(ctx, batch.batch_id).status is BatchStatus.COMMITTED
        assert start_batch(ctx, "e2e").status is BatchStatus.EMPTY
    source.close()
