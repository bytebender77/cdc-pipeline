"""Debezium message → NormalisedEvent (docs/DESIGN.md §6). Pure functions."""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import datetime
from typing import Any, get_args

from cdc_pipeline.errors import EnvelopeError
from cdc_pipeline.timeutil import from_epoch_ms
from cdc_pipeline.types import ENTITIES, Entity, NormalisedEvent, Op, RawEvent

_INT64_LIMIT = 2**63


def entity_for_topic(topic: str, prefix: str) -> Entity:
    for entity in ENTITIES:
        if topic == f"{prefix}.public.{entity}":
            return entity
    raise EnvelopeError(f"unknown topic: {topic!r}")


def _object(payload: Mapping[str, Any], key: str) -> Mapping[str, Any]:
    value = payload.get(key)
    if not isinstance(value, dict):
        raise EnvelopeError(f"`{key}` is missing or not an object")
    return value


def _integer(source: Mapping[str, Any], key: str) -> int:
    value = source.get(key)
    # type(), not isinstance(): JSON true/false would otherwise count as 1/0
    if type(value) is not int or not -_INT64_LIMIT <= value < _INT64_LIMIT:
        raise EnvelopeError(f"`source.{key}` is missing or not a 64-bit integer")
    return value


def normalise(raw: RawEvent, topic_prefix: str) -> NormalisedEvent | None:
    """Return None for a tombstone; raise EnvelopeError for a message we cannot understand."""
    if raw.message_value is None:
        return None
    entity = entity_for_topic(raw.kafka_topic, topic_prefix)
    try:
        payload = json.loads(raw.message_value)
    except (ValueError, RecursionError) as exc:
        raise EnvelopeError(f"invalid JSON: {exc}") from exc
    if not isinstance(payload, dict):
        raise EnvelopeError("message is not a JSON object")
    op: Op | None = next((known for known in get_args(Op) if payload.get("op") == known), None)
    if op is None:
        raise EnvelopeError(f"unknown op: {payload.get('op')!r}")
    source = _object(payload, "source")
    try:
        source_ts = from_epoch_ms(_integer(source, "ts_ms"))
    except OverflowError as exc:
        raise EnvelopeError("`source.ts_ms` is out of range") from exc
    return NormalisedEvent(
        entity=entity,
        op=op,
        row=_object(payload, "before" if op == "d" else "after"),
        source_lsn=_integer(source, "lsn"),
        source_ts=source_ts,
        is_snapshot=op == "r",
        kafka_topic=raw.kafka_topic,
        kafka_partition=raw.kafka_partition,
        kafka_offset=raw.kafka_offset,
        message_value=raw.message_value,
    )


def compute_event_ts(event: NormalisedEvent, record: Mapping[str, Any]) -> datetime:
    """When this state became true: the commit time, or for a snapshot row its `updated_at`."""
    if event.op == "r":
        updated_at: datetime = record["updated_at"]
        return updated_at
    return event.source_ts
