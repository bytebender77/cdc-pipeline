from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from builders import make_envelope, make_raw_event

from cdc_pipeline.envelope import compute_event_ts, entity_for_topic, normalise
from cdc_pipeline.errors import EnvelopeError
from cdc_pipeline.timeutil import from_epoch_ms
from cdc_pipeline.types import NormalisedEvent

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "debezium"
CASES = [
    ("customers_read", "customers", "r"),
    ("customers_create", "customers", "c"),
    ("customers_update", "customers", "u"),
    ("customers_delete", "customers", "d"),
    ("products_update", "products", "u"),
    ("orders_create", "orders", "c"),
]
TOPIC = "cdc.public.customers"
ROW = {"customer_id": 7}


def event(value: str | None, topic: str = TOPIC) -> NormalisedEvent | None:
    return normalise(make_raw_event(topic, 1, 5, value), "cdc")


def envelope(op: str = "u", **changes: Any) -> str:
    payload = json.loads(make_envelope("customers", op, ROW, 100, 1_000))
    for key, value in changes.items():
        if key.startswith("source_"):
            payload["source"][key.removeprefix("source_")] = value
        else:
            payload[key] = value
    return json.dumps(payload)


@pytest.mark.parametrize(("name", "entity", "op"), CASES)
def test_real_fixtures_normalise(name: str, entity: str, op: str) -> None:
    text = (FIXTURES / f"{name}.json").read_text()
    payload = json.loads(text)
    result = event(text, f"cdc.public.{entity}")
    assert result is not None
    assert (result.entity, result.op) == (entity, op)
    assert result.row == payload["before" if op == "d" else "after"]
    assert result.source_lsn == payload["source"]["lsn"]
    assert result.source_ts == from_epoch_ms(payload["source"]["ts_ms"])
    assert result.source_ts.tzinfo is UTC
    assert result.is_snapshot is (op == "r")
    assert (result.kafka_topic, result.kafka_partition, result.kafka_offset) == (
        f"cdc.public.{entity}",
        1,
        5,
    )
    assert result.message_value == text


def test_tombstone_is_none() -> None:
    assert event(None) is None


def test_entity_for_topic() -> None:
    assert entity_for_topic("shop.public.orders", "shop") == "orders"
    for topic in ("cdc.public.invoices", "other.public.orders", "cdc.orders"):
        with pytest.raises(EnvelopeError, match="unknown topic"):
            entity_for_topic(topic, "cdc")


@pytest.mark.parametrize(
    ("value", "message"),
    [
        ("{not json", "invalid JSON"),
        ("[1, 2]", "not a JSON object"),
        (envelope(op="x"), "unknown op"),
        (envelope(source=None), "source"),
        (envelope(source={"ts_ms": 1}), "source.lsn"),
        (envelope(source_lsn="100"), "source.lsn"),
        (envelope(source_lsn=True), "source.lsn"),
        (envelope(source_lsn=2**63), "source.lsn"),
        (envelope(source={"lsn": 1}), "source.ts_ms"),
        (envelope(source_ts_ms=10**18), "out of range"),
        (envelope("u", after=None), "after"),
        (envelope("c", after="row"), "after"),
        (envelope("r", after=None), "after"),
        (envelope("d", before=None), "before"),
    ],
)
def test_malformed_messages_raise(value: str, message: str) -> None:
    with pytest.raises(EnvelopeError, match=message):
        event(value)


def test_unknown_topic_raises() -> None:
    with pytest.raises(EnvelopeError, match="unknown topic"):
        event(envelope(), "cdc.public.invoices")


@pytest.mark.parametrize(
    ("op", "from_row"), [("r", True), ("c", False), ("u", False), ("d", False)]
)
def test_compute_event_ts(op: str, from_row: bool) -> None:
    updated_at = datetime(2020, 1, 1, tzinfo=UTC)
    result = event(envelope(op))
    assert result is not None
    expected = updated_at if from_row else result.source_ts
    assert compute_event_ts(result, {"updated_at": updated_at}) == expected
