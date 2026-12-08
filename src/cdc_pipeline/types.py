"""Types shared between modules (docs/INTERFACES.md §3.1)."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any, Literal

Entity = Literal["customers", "products", "orders"]
ENTITIES: tuple[Entity, ...] = ("customers", "products", "orders")
Op = Literal["c", "u", "d", "r"]  # create, update, delete, read (snapshot)
GateAction = Literal["BLOCK", "QUARANTINE", "ALERT"]
ViolationLevel = Literal["SCHEMA", "ROW"]
Row = dict[str, Any]  # keys are exactly the column names of one warehouse table

_PRIMARY_KEY_COLUMNS: dict[Entity, str] = {
    "customers": "customer_id",
    "products": "product_id",
    "orders": "order_id",
}


class BatchStatus(StrEnum):
    STARTED = "STARTED"  # offsets planned, nothing read yet
    EXTRACTED = "EXTRACTED"  # raw_cdc_events written
    STAGED = "STAGED"  # stg_* and quarantine_events written, validate gates passed
    AUDITED = "AUDITED"  # staging audits passed
    PUBLISHED = "PUBLISHED"  # dims/fact committed in warehouse (same transaction as this status)
    COMMITTED = "COMMITTED"  # Kafka offsets committed (terminal success)
    EMPTY = "EMPTY"  # no events in planned ranges (terminal)
    BLOCKED = "BLOCKED"  # a BLOCK gate or invariant failed (terminal)
    ABANDONED = "ABANDONED"  # superseded by recovery before publish (terminal)


class Rule(StrEnum):
    ENVELOPE_INVALID = "ENVELOPE_INVALID"
    UNKNOWN_COLUMN = "UNKNOWN_COLUMN"  # SCHEMA
    MISSING_COLUMN = "MISSING_COLUMN"  # SCHEMA
    PK_INVALID = "PK_INVALID"
    TYPE_MISMATCH = "TYPE_MISMATCH"
    NOT_NULL = "NOT_NULL"
    REGEX = "REGEX"
    ALLOWED_VALUES = "ALLOWED_VALUES"
    MIN = "MIN"
    MAX = "MAX"
    MAX_LENGTH = "MAX_LENGTH"
    NOT_IN_FUTURE = "NOT_IN_FUTURE"


@dataclass(frozen=True)
class OffsetRange:
    topic: str
    partition: int
    start_offset: int  # inclusive; first offset to read
    end_offset: int  # exclusive; also the offset to commit after publish

    @property
    def count(self) -> int:
        return self.end_offset - self.start_offset

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> OffsetRange:
        return cls(
            topic=d["topic"],
            partition=d["partition"],
            start_offset=d["start_offset"],
            end_offset=d["end_offset"],
        )


@dataclass(frozen=True)
class RawEvent:
    batch_id: str
    kafka_topic: str
    kafka_partition: int
    kafka_offset: int
    kafka_timestamp: datetime | None
    message_key: str | None  # UTF-8 JSON text
    message_value: str | None  # UTF-8 JSON text; None = tombstone
    extracted_at: datetime

    def to_row(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> RawEvent:
        return cls(
            batch_id=row["batch_id"],
            kafka_topic=row["kafka_topic"],
            kafka_partition=row["kafka_partition"],
            kafka_offset=row["kafka_offset"],
            kafka_timestamp=row["kafka_timestamp"],
            message_key=row["message_key"],
            message_value=row["message_value"],
            extracted_at=row["extracted_at"],
        )


@dataclass(frozen=True)
class NormalisedEvent:
    entity: Entity
    op: Op
    row: Mapping[str, Any]  # Debezium `after` for c/u/r, `before` for d; untyped JSON values
    source_lsn: int  # source.lsn
    source_ts: datetime  # source.ts_ms (commit time)
    is_snapshot: bool  # op == "r"
    kafka_topic: str
    kafka_partition: int
    kafka_offset: int
    message_value: str  # original JSON text (kept for quarantine)


@dataclass(frozen=True)
class Violation:
    rule: Rule
    level: ViolationLevel  # SCHEMA only for UNKNOWN_COLUMN / MISSING_COLUMN
    column: str | None
    message: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule": self.rule.value,
            "level": self.level,
            "column": self.column,
            "message": self.message,
        }


@dataclass(frozen=True)
class ValidationResult:
    event: NormalisedEvent
    contract_version: int
    record: Mapping[str, Any] | None  # typed values keyed by contract column; None if not ok
    violations: tuple[Violation, ...]

    @property
    def ok(self) -> bool:
        return not self.violations

    @property
    def has_schema_violation(self) -> bool:
        return any(v.level == "SCHEMA" for v in self.violations)

    @property
    def primary_key_value(self) -> str | None:
        value = self.event.row.get(_PRIMARY_KEY_COLUMNS[self.event.entity])
        return None if value is None else str(value)


@dataclass(frozen=True)
class GateResult:
    gate_id: str  # "G2".."G14", "P0".."P3", "M1".."M6"
    name: str  # e.g. "quarantine_rate"
    action: GateAction
    passed: bool
    entity: Entity | None
    observed: float | None
    threshold: float | None
    message: str
    overridden: bool = False  # True if a BLOCK was downgraded by --allow-gates

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ChangeSet:
    table: str  # target table name
    key_column: str  # customer_sk | product_sk | order_id
    rows: tuple[Mapping[str, Any], ...]  # full target rows
    mode: Literal["upsert", "replace"] = "upsert"  # replace = delete ALL rows, then insert


@dataclass(frozen=True)
class ChangeCounters:
    applied: int = 0  # events that changed a target row
    stale: int = 0  # source_lsn <= last applied lsn for the key
    no_change: int = 0  # tracked attributes unchanged
    unknown_delete: int = 0  # delete for a key never seen

    @property
    def noop(self) -> int:
        return self.stale + self.no_change + self.unknown_delete

    def __add__(self, other: ChangeCounters) -> ChangeCounters:
        return ChangeCounters(
            applied=self.applied + other.applied,
            stale=self.stale + other.stale,
            no_change=self.no_change + other.no_change,
            unknown_delete=self.unknown_delete + other.unknown_delete,
        )

    def to_dict(self) -> dict[str, int]:
        return asdict(self)


@dataclass(frozen=True)
class InvariantCheck:
    check_id: str  # "P0_batch_marked", "P1_customer", ...
    description: str
    sql: str  # template; returns exactly one row with INT column `violations`


@dataclass(frozen=True)
class PartitionLag:
    topic: str
    partition: int
    committed_offset: int | None
    high_watermark: int
    lag: int  # high_watermark - (committed_offset or low_watermark)


def _dump_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True)


@dataclass(frozen=True)
class BatchRecord:
    """One batch_metadata row, decoded."""

    batch_id: str
    status: BatchStatus
    triggered_by: str
    started_at: datetime
    updated_at: datetime
    finished_at: datetime | None
    published_at: datetime | None
    committed_at: datetime | None
    offset_ranges: tuple[OffsetRange, ...]
    contract_versions: Mapping[str, int] | None
    events_total: int | None
    events_skipped: int | None
    events_staged: int | None
    events_quarantined: int | None
    events_applied: int | None
    events_noop: int | None
    max_source_ts: datetime | None
    gate_results: tuple[GateResult, ...]
    step_durations_ms: Mapping[str, int]
    error_message: str | None

    def to_row(self) -> dict[str, Any]:
        versions = self.contract_versions
        return {
            "batch_id": self.batch_id,
            "status": self.status.value,
            "triggered_by": self.triggered_by,
            "started_at": self.started_at,
            "updated_at": self.updated_at,
            "finished_at": self.finished_at,
            "published_at": self.published_at,
            "committed_at": self.committed_at,
            "offset_ranges": _dump_json([r.to_dict() for r in self.offset_ranges]),
            "contract_versions": None if versions is None else _dump_json(dict(versions)),
            "events_total": self.events_total,
            "events_skipped": self.events_skipped,
            "events_staged": self.events_staged,
            "events_quarantined": self.events_quarantined,
            "events_applied": self.events_applied,
            "events_noop": self.events_noop,
            "max_source_ts": self.max_source_ts,
            "gate_results": _dump_json([g.to_dict() for g in self.gate_results]),
            "step_durations_ms": _dump_json(dict(self.step_durations_ms)),
            "error_message": self.error_message,
        }

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> BatchRecord:
        versions = row["contract_versions"]
        return cls(
            batch_id=row["batch_id"],
            status=BatchStatus(row["status"]),
            triggered_by=row["triggered_by"],
            started_at=row["started_at"],
            updated_at=row["updated_at"],
            finished_at=row["finished_at"],
            published_at=row["published_at"],
            committed_at=row["committed_at"],
            offset_ranges=tuple(OffsetRange.from_dict(d) for d in json.loads(row["offset_ranges"])),
            contract_versions=None if versions is None else json.loads(versions),
            events_total=row["events_total"],
            events_skipped=row["events_skipped"],
            events_staged=row["events_staged"],
            events_quarantined=row["events_quarantined"],
            events_applied=row["events_applied"],
            events_noop=row["events_noop"],
            max_source_ts=row["max_source_ts"],
            gate_results=tuple(GateResult(**d) for d in json.loads(row["gate_results"])),
            step_durations_ms=json.loads(row["step_durations_ms"]),
            error_message=row["error_message"],
        )
