"""Small builders for test data. Import as `from builders import ...`."""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from cdc_pipeline.types import RawEvent, Row
from cdc_pipeline.warehouse.schema import STAGING_TABLES, TABLES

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


_STG_DEFAULTS: dict[str, dict[str, Any]] = {
    "customers": {
        "name": "Asha Rao",
        "email": "asha@example.com",
        "city": "Pune",
        "tier": "silver",
    },
    "products": {"name": "Widget", "category": "books", "price": Decimal("20.00")},
    "orders": {"customer_id": 1, "product_id": 1, "quantity": 2, "status": "placed"},
}
_KEYS = {"customers": "customer_id", "products": "product_id", "orders": "order_id"}


def make_stg_row(
    entity: str,
    op: str,
    key: int,
    lsn: int,
    event_ts: datetime,
    offset: int = 0,
    batch_id: str = "b_20261209T101500_3fa9c2",
    **values: Any,
) -> Row:
    """A stg_<entity> row as validate writes it. A delete carries only its key."""
    row: Row = dict.fromkeys(TABLES[STAGING_TABLES[entity]].column_names)  # type: ignore[index]
    if op != "d":
        row.update(_STG_DEFAULTS[entity], updated_at=event_ts)
    row.update(values)
    row.update(
        {_KEYS[entity]: key},
        batch_id=batch_id,
        kafka_topic=f"cdc.public.{entity}",
        kafka_partition=0,
        kafka_offset=offset,
        source_op=op,
        source_lsn=lsn,
        source_ts=event_ts,
        event_ts=event_ts,
        is_snapshot=op == "r",
        contract_version=1,
        staged_at=_EXTRACTED_AT,
    )
    assert set(row) == set(TABLES[STAGING_TABLES[entity]].column_names)  # type: ignore[index]
    return row


_MESSAGE_DEFAULTS: dict[str, dict[str, Any]] = {
    "customers": {
        "name": "Asha Rao",
        "email": "asha@example.com",
        "city": "Pune",
        "tier": "silver",
    },
    "products": {"name": "Widget", "category": "books", "price": "20.00"},
    "orders": {"customer_id": 1, "product_id": 1, "quantity": 2, "status": "placed"},
}


def make_message(entity: str, op: str, key: int, lsn: int, ts: datetime, **values: Any) -> str:
    """A Debezium value for `entity` as Kafka would hold it; `ts` is the commit time.

    `updated_at` defaults to `ts`; pass a datetime or an ISO string to set it. For a snapshot
    read that is what becomes the event time.
    """
    row: dict[str, Any] = {
        _KEYS[entity]: key,
        **_MESSAGE_DEFAULTS[entity],
        "updated_at": ts,
        **values,
    }
    row = {
        name: value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        if isinstance(value, datetime)
        else value
        for name, value in row.items()
    }
    return make_envelope(entity, op, row, lsn=lsn, ts_ms=int(ts.timestamp() * 1000))
