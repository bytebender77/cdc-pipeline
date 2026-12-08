from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime

from cdc_pipeline.types import (
    BatchRecord,
    BatchStatus,
    ChangeCounters,
    GateResult,
    NormalisedEvent,
    OffsetRange,
    RawEvent,
    Rule,
    ValidationResult,
    Violation,
)

NOW = datetime(2026, 12, 9, 10, 15, 0, tzinfo=UTC)
RANGE = OffsetRange(topic="cdc.public.orders", partition=2, start_offset=10, end_offset=25)


def _record() -> BatchRecord:
    gate = GateResult(
        gate_id="G8",
        name="quarantine_rate",
        action="ALERT",
        passed=False,
        entity="customers",
        observed=0.1,
        threshold=0.05,
        message="too many bad rows",
        overridden=True,
    )
    return BatchRecord(
        batch_id="b_20261209T101500_3fa9c2",
        status=BatchStatus.STAGED,
        triggered_by="cli",
        started_at=NOW,
        updated_at=NOW,
        finished_at=None,
        published_at=None,
        committed_at=None,
        offset_ranges=(RANGE,),
        contract_versions={"customers": 1, "orders": 2},
        events_total=15,
        events_skipped=1,
        events_staged=12,
        events_quarantined=2,
        events_applied=None,
        events_noop=None,
        max_source_ts=NOW,
        gate_results=(gate,),
        step_durations_ms={"extract": 812},
        error_message=None,
    )


def _event(row: dict[str, object]) -> NormalisedEvent:
    return NormalisedEvent(
        entity="customers",
        op="u",
        row=row,
        source_lsn=2000,
        source_ts=NOW,
        is_snapshot=False,
        kafka_topic="cdc.public.customers",
        kafka_partition=1,
        kafka_offset=15,
        message_value="{}",
    )


def test_offset_range_count_and_round_trip() -> None:
    assert RANGE.count == 15
    assert RANGE.to_dict() == {
        "topic": "cdc.public.orders",
        "partition": 2,
        "start_offset": 10,
        "end_offset": 25,
    }
    assert OffsetRange.from_dict(RANGE.to_dict()) == RANGE


def test_raw_event_round_trip() -> None:
    event = RawEvent("b", "cdc.public.orders", 0, 5, None, '{"order_id": 1}', None, NOW)
    assert RawEvent.from_row(event.to_row()) == event


def test_batch_record_round_trip_encodes_json_columns() -> None:
    record = _record()
    row = record.to_row()
    for column in ("offset_ranges", "contract_versions", "gate_results", "step_durations_ms"):
        assert isinstance(row[column], str)
        json.loads(row[column])
    assert row["status"] == "STAGED"
    assert BatchRecord.from_row(row) == record


def test_batch_record_round_trip_with_null_contract_versions() -> None:
    record = replace(_record(), contract_versions=None, gate_results=(), step_durations_ms={})
    row = record.to_row()
    assert row["contract_versions"] is None
    assert (row["gate_results"], row["step_durations_ms"]) == ("[]", "{}")
    assert BatchRecord.from_row(row) == record


def test_change_counters() -> None:
    total = ChangeCounters(applied=4, stale=2) + ChangeCounters(no_change=2, unknown_delete=1)
    assert total == ChangeCounters(applied=4, stale=2, no_change=2, unknown_delete=1)
    assert total.noop == 5
    assert total.to_dict() == {"applied": 4, "stale": 2, "no_change": 2, "unknown_delete": 1}


def test_validation_result_flags() -> None:
    ok = ValidationResult(_event({"customer_id": 42}), 1, {"customer_id": 42}, ())
    assert ok.ok and not ok.has_schema_violation

    row_error = Violation(Rule.REGEX, "ROW", "email", "bad email")
    schema_error = Violation(Rule.UNKNOWN_COLUMN, "SCHEMA", "loyalty_points", "unknown")
    bad_row = ValidationResult(_event({}), 1, None, (row_error,))
    drift = ValidationResult(_event({}), 1, None, (row_error, schema_error))
    assert not bad_row.ok and not bad_row.has_schema_violation
    assert drift.has_schema_violation
    assert schema_error.to_dict() == {
        "rule": "UNKNOWN_COLUMN",
        "level": "SCHEMA",
        "column": "loyalty_points",
        "message": "unknown",
    }


def test_validation_result_primary_key_value() -> None:
    assert ValidationResult(_event({"customer_id": 42}), 1, None, ()).primary_key_value == "42"
    assert ValidationResult(_event({"customer_id": "x7"}), 1, None, ()).primary_key_value == "x7"
    assert ValidationResult(_event({"customer_id": None}), 1, None, ()).primary_key_value is None
    assert ValidationResult(_event({}), 1, None, ()).primary_key_value is None
