"""Validate an event against its contract (docs/DESIGN.md §7.4). Pure functions.

Violations accumulate; nothing stops at the first one. Messages name the column and the rule but
not the value: the quarantine row already keeps the whole message.
"""

from __future__ import annotations

import json
import re
from collections.abc import Sequence
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any

from cdc_pipeline.contracts.models import CheckSpec, ColumnSpec, ColumnType, Contract
from cdc_pipeline.envelope import compute_event_ts
from cdc_pipeline.errors import EnvelopeError
from cdc_pipeline.timeutil import parse_iso_utc
from cdc_pipeline.types import (
    Entity,
    NormalisedEvent,
    RawEvent,
    Row,
    Rule,
    ValidationResult,
    Violation,
)
from cdc_pipeline.warehouse.schema import STAGING_TABLES, TABLES

# What the warehouse columns can hold; anything bigger must not reach an insert.
_INT64_LIMIT = 2**63
_DECIMAL_LIMIT = Decimal(10) ** 16  # DECIMAL(18,2)
_CENT = Decimal("0.01")


def coerce_value(value: Any, column_type: ColumnType) -> Any:
    """The typed value, or ValueError. The caller handles nulls."""
    if column_type == "integer":
        if type(value) is int and -_INT64_LIMIT <= value < _INT64_LIMIT:
            return value
    elif column_type == "string":
        if isinstance(value, str):
            return value
    elif column_type == "boolean":
        if type(value) is bool:
            return value
    elif column_type == "decimal":
        if isinstance(value, str) or type(value) is int:
            try:
                number = Decimal(value)
                if number.is_finite() and abs(number) < _DECIMAL_LIMIT:
                    quantized = number.quantize(_CENT)
                    if quantized == number:
                        return quantized
            except InvalidOperation:
                pass
    elif isinstance(value, str):  # timestamp
        try:
            return parse_iso_utc(value)
        except OverflowError as exc:
            raise ValueError("timestamp out of range") from exc
    raise ValueError(f"not a valid {column_type}")


def _passes(check: CheckSpec, value: Any, reference_time: datetime) -> bool:
    if check.kind == "regex":
        return re.fullmatch(check.value, value) is not None
    if check.kind == "allowed_values":
        return bool(value in check.value)
    if check.kind == "min":
        return bool(value >= check.value)
    if check.kind == "max":
        return bool(value <= check.value)
    if check.kind == "max_length":
        return bool(len(value) <= check.value)
    return bool(value <= reference_time + timedelta(seconds=check.value))  # not_in_future


def _row_violation(rule: Rule, column: str | None, message: str) -> Violation:
    return Violation(rule, "ROW", column, message)


def _check_column(
    column: ColumnSpec,
    value: Any,
    is_key: bool,
    reference_time: datetime,
    violations: list[Violation],
) -> Any:
    """The typed value; appends to `violations` instead of raising."""
    name = column.name
    if value is None:
        if is_key:
            violations.append(_row_violation(Rule.PK_INVALID, name, f"{name} is null"))
        elif not column.nullable:
            violations.append(_row_violation(Rule.NOT_NULL, name, f"{name} is null"))
        return None
    try:
        typed = coerce_value(value, column.type)
    except ValueError:
        rule = Rule.PK_INVALID if is_key else Rule.TYPE_MISMATCH
        violations.append(_row_violation(rule, name, f"{name} is not a valid {column.type}"))
        return None
    for check in column.checks:
        if not _passes(check, typed, reference_time):
            rule = Rule(check.kind.upper())
            violations.append(_row_violation(rule, name, f"{name} fails {check.kind}"))
    return typed


def _validate_delete(
    event: NormalisedEvent, contract: Contract
) -> tuple[dict[str, Any], list[Violation]]:
    """Only the key matters for a delete: a delete must never get stuck on other columns."""
    key = contract.primary_key
    try:
        value = coerce_value(event.row.get(key), "integer")
    except ValueError:
        message = f"{key} is missing or not an integer"
        return {}, [_row_violation(Rule.PK_INVALID, key, message)]
    return {key: value}, []


def _validate_row(
    event: NormalisedEvent, contract: Contract, reference_time: datetime
) -> tuple[dict[str, Any], list[Violation]]:
    row = event.row
    declared = set(contract.column_names)
    violations = [
        Violation(Rule.UNKNOWN_COLUMN, "SCHEMA", name, f"{name} is not in the contract")
        for name in sorted(set(row) - declared - set(contract.ignored_columns))
    ]
    violations += [
        Violation(Rule.MISSING_COLUMN, "SCHEMA", name, f"{name} is missing from the event")
        for name in contract.column_names
        if name not in row
    ]
    record = {
        column.name: _check_column(
            column,
            row[column.name],
            column.name == contract.primary_key,
            reference_time,
            violations,
        )
        for column in contract.columns
        if column.name in row
    }
    return record, violations


def validate_event(
    event: NormalisedEvent, contract: Contract, reference_time: datetime
) -> ValidationResult:
    """`reference_time` is the batch's started_at, so a replay gives the same answer."""
    if event.op == "d":
        record, violations = _validate_delete(event, contract)
    else:
        record, violations = _validate_row(event, contract, reference_time)
    return ValidationResult(
        event=event,
        contract_version=contract.contract_version,
        record=None if violations else record,
        violations=tuple(violations),
    )


def to_staging_row(result: ValidationResult, batch_id: str, staged_at: datetime) -> Row:
    if result.record is None or not result.ok:
        raise ValueError("only a valid result can be staged")
    event, record = result.event, result.record
    row: Row = dict.fromkeys(TABLES[STAGING_TABLES[event.entity]].column_names)
    row.update((name, value) for name, value in record.items() if name in row)
    row.update(
        batch_id=batch_id,
        kafka_topic=event.kafka_topic,
        kafka_partition=event.kafka_partition,
        kafka_offset=event.kafka_offset,
        source_op=event.op,
        source_lsn=event.source_lsn,
        source_ts=event.source_ts,
        event_ts=compute_event_ts(event, record),
        is_snapshot=event.is_snapshot,
        contract_version=result.contract_version,
        staged_at=staged_at,
    )
    return row


def _violations_columns(violations: Sequence[Violation]) -> Row:
    return {
        "violation_rules": ",".join(sorted({v.rule.value for v in violations})),
        "violations": json.dumps([v.to_dict() for v in violations]),
    }


def to_quarantine_row(result: ValidationResult, batch_id: str, quarantined_at: datetime) -> Row:
    event = result.event
    return {
        "batch_id": batch_id,
        "kafka_topic": event.kafka_topic,
        "kafka_partition": event.kafka_partition,
        "kafka_offset": event.kafka_offset,
        "entity": event.entity,
        "source_op": event.op,
        "primary_key_value": result.primary_key_value,
        "source_lsn": event.source_lsn,
        "contract_version": result.contract_version,
        **_violations_columns(result.violations),
        "message_value": event.message_value,
        "quarantined_at": quarantined_at,
    }


def envelope_quarantine_row(
    raw: RawEvent, entity: Entity | None, error: EnvelopeError, quarantined_at: datetime
) -> Row:
    violation = _row_violation(Rule.ENVELOPE_INVALID, None, str(error))
    return {
        "batch_id": raw.batch_id,
        "kafka_topic": raw.kafka_topic,
        "kafka_partition": raw.kafka_partition,
        "kafka_offset": raw.kafka_offset,
        "entity": entity,
        "source_op": None,
        "primary_key_value": None,
        "source_lsn": None,
        "contract_version": None,
        **_violations_columns([violation]),
        "message_value": raw.message_value,
        "quarantined_at": quarantined_at,
    }
