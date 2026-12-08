"""Small builders for test data. Import as `from builders import ...`."""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from cdc_pipeline.types import RawEvent

_EXTRACTED_AT = datetime(2026, 12, 9, 10, 15, 0, tzinfo=UTC)


def make_envelope(
    entity: str,
    op: str,
    row: Mapping[str, Any],
    lsn: int,
    ts_ms: int,
    before: Mapping[str, Any] | None = None,
) -> str:
    """A Debezium value. `row` is `after`, or `before` for a delete."""
    after: Mapping[str, Any] | None = row
    if op == "d":
        before, after = row if before is None else before, None
    source = {
        "schema": "public",
        "table": entity,
        "lsn": lsn,
        "ts_ms": ts_ms,
        "snapshot": "true" if op == "r" else "false",
    }
    return json.dumps(
        {"before": before, "after": after, "source": source, "op": op, "ts_ms": ts_ms}
    )


def make_raw_event(
    topic: str,
    partition: int,
    offset: int,
    value: str | None,
    batch_id: str = "b_20261209T101500_3fa9c2",
) -> RawEvent:
    return RawEvent(
        batch_id=batch_id,
        kafka_topic=topic,
        kafka_partition=partition,
        kafka_offset=offset,
        kafka_timestamp=_EXTRACTED_AT,
        message_key=None,
        message_value=value,
        extracted_at=_EXTRACTED_AT,
    )
