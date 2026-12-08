"""Source changes arriving in Kafka (`make up`, then `make test-e2e`).

These tests commit real rows, because Debezium only sees committed changes, and delete them
again. Seed before the connector is first registered, so the snapshot has rows to read.
"""

from __future__ import annotations

import json
import os
import random
import time
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import psycopg
import pytest
from confluent_kafka import Consumer, TopicPartition

from cdc_pipeline.config import Settings, load_settings
from cdc_pipeline.connector import (
    ConnectClient,
    is_running,
    register_connector,
    render_connector_config,
)
from cdc_pipeline.generator.seed import seed_database

pytestmark = pytest.mark.e2e

TEMPLATE = Path(__file__).resolve().parents[2] / "debezium" / "postgres-connector.json"
TIMEOUT_S = 30
Event = tuple[dict[str, Any], dict[str, Any], int]  # key, value, partition


@pytest.fixture(scope="module")
def live() -> Settings:
    """The real settings; seeds an empty source, then makes sure the connector runs."""
    settings = load_settings()
    with psycopg.connect(settings.source_dsn(), autocommit=True, connect_timeout=5) as conn:
        found = conn.execute("SELECT count(*) FROM customers").fetchone()
        if found is not None and found[0] == 0:
            seed_database(conn, 5, 3, 5, random.Random(42))
    config = render_connector_config(TEMPLATE, os.environ)
    status = register_connector(
        ConnectClient(settings.connect_url), settings.connector_name, config
    )
    assert is_running(status), status
    return settings


@pytest.fixture
def source(live: Settings) -> Iterator[psycopg.Connection[Any]]:
    with psycopg.connect(live.source_dsn(), autocommit=True, connect_timeout=5) as conn:
        yield conn


class TopicReader:
    """Reads every partition of a topic, from the start or from its current end."""

    def __init__(self, settings: Settings, topic: str, from_start: bool = False) -> None:
        self.consumer = Consumer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "group.id": f"e2e-{uuid.uuid4().hex}",
                "enable.auto.commit": False,
            }
        )
        self.ends: dict[int, int] = {}
        assignment = []
        for partition in self.consumer.list_topics(topic, timeout=10).topics[topic].partitions:
            low, high = self.consumer.get_watermark_offsets(
                TopicPartition(topic, partition), timeout=10
            )
            self.ends[partition] = high
            assignment.append(TopicPartition(topic, partition, low if from_start else high))
        self.consumer.assign(assignment)

    def events(self) -> Iterator[Event]:
        deadline = time.monotonic() + TIMEOUT_S
        while time.monotonic() < deadline:
            message = self.consumer.poll(0.5)
            if message is None or message.error():
                continue
            yield json.loads(message.key()), json.loads(message.value()), message.partition()

    def wait_for(self, match: Callable[[dict[str, Any]], bool]) -> Event:
        for key, value, partition in self.events():
            if match(value):
                return key, value, partition
        raise AssertionError(f"no matching event within {TIMEOUT_S} s")


def change(op: str, column: str, pk: int) -> Callable[[dict[str, Any]], bool]:
    return lambda value: value["op"] == op and (value["after"] or value["before"])[column] == pk


def test_topics_have_three_partitions(live: Settings) -> None:
    consumer = Consumer({"bootstrap.servers": live.kafka_bootstrap_servers, "group.id": "e2e"})
    topics = consumer.list_topics(timeout=10).topics
    consumer.close()
    for topic in (*live.topics, "__debezium-heartbeat.cdc"):
        assert len(topics[topic].partitions) == 3, topic


def test_snapshot_events_exist_for_seeded_customers(live: Settings) -> None:
    reader = TopicReader(live, live.topic_for("customers"), from_start=True)
    unread = {partition for partition, end in reader.ends.items() if end > 0}
    snapshot: list[tuple[dict[str, Any], dict[str, Any]]] = []
    seen: dict[int, int] = {}
    for key, value, partition in reader.events():
        if value["op"] == "r":
            snapshot.append((key, value))
        seen[partition] = seen.get(partition, 0) + 1
        if seen[partition] >= reader.ends[partition]:
            unread.discard(partition)
        if not unread:
            break
    reader.consumer.close()

    assert snapshot, "no snapshot events: seed before registering (`make reset`, then start over)"
    assert all(key == {"customer_id": value["after"]["customer_id"]} for key, value in snapshot)
    assert all(value["before"] is None for _, value in snapshot)
    assert len({value["source"]["lsn"] for _, value in snapshot}) == 1


def test_insert_update_delete_produce_events(
    live: Settings, source: psycopg.Connection[Any]
) -> None:
    reader = TopicReader(live, live.topic_for("customers"))
    row = source.execute(
        "INSERT INTO customers (name, email, city, tier) "
        "VALUES ('E2E Test', 'e2e.test1@example.com', 'Pune', 'silver') RETURNING customer_id"
    ).fetchone()
    assert row is not None
    pk = row[0]
    try:
        created = reader.wait_for(change("c", "customer_id", pk))
        source.execute("UPDATE customers SET tier = 'gold' WHERE customer_id = %s", [pk])
        updated = reader.wait_for(change("u", "customer_id", pk))
    finally:
        source.execute("DELETE FROM customers WHERE customer_id = %s", [pk])
    deleted = reader.wait_for(change("d", "customer_id", pk))
    reader.consumer.close()

    events = [created, updated, deleted]
    assert all(key == {"customer_id": pk} for key, _, _ in events)
    assert len({partition for _, _, partition in events}) == 1  # one key, one partition
    lsns = [value["source"]["lsn"] for _, value, _ in events]
    assert lsns == sorted(lsns) and len(set(lsns)) == 3

    insert, update, delete = (value for _, value, _ in events)
    assert insert["before"] is None
    assert insert["after"]["updated_at"].endswith("Z")
    assert update["before"] == insert["after"]  # the full old row (REPLICA IDENTITY FULL)
    assert update["after"]["tier"] == "gold"
    assert delete["after"] is None
    assert delete["before"] == update["after"]


def test_price_arrives_as_a_string(live: Settings, source: psycopg.Connection[Any]) -> None:
    reader = TopicReader(live, live.topic_for("products"))
    row = source.execute(
        "INSERT INTO products (name, category, price) VALUES ('E2E item', 'books', 19.90) "
        "RETURNING product_id"
    ).fetchone()
    assert row is not None
    try:
        key, value, _ = reader.wait_for(change("c", "product_id", row[0]))
    finally:
        source.execute("DELETE FROM products WHERE product_id = %s", [row[0]])
        reader.consumer.close()
    assert key == {"product_id": row[0]}
    assert value["after"]["price"] == "19.90"
