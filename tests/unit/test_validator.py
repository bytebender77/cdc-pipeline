from __future__ import annotations

import json
import random
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from builders import make_envelope, make_raw_event

from cdc_pipeline.contracts import ContractRegistry, validate_event
from cdc_pipeline.contracts.loader import load_contract
from cdc_pipeline.contracts.models import ColumnType
from cdc_pipeline.contracts.validator import (
    coerce_value,
    envelope_quarantine_row,
    to_quarantine_row,
    to_staging_row,
)
from cdc_pipeline.envelope import normalise
from cdc_pipeline.errors import EnvelopeError
from cdc_pipeline.generator.bad_data import BAD_KINDS_BY_ENTITY, BadKind, make_bad_values
from cdc_pipeline.generator.seed import new_customer_values, new_order_values, new_product_values
from cdc_pipeline.timeutil import isoformat_z
from cdc_pipeline.types import Entity, Rule, ValidationResult
from cdc_pipeline.warehouse.schema import STAGING_TABLES, TABLES

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "debezium"
NOW = datetime(2026, 12, 9, 10, 15, 0, tzinfo=UTC)
STAMP = "2026-12-09T10:00:00.000000Z"
ROWS: dict[Entity, dict[str, Any]] = {
    "customers": {
        "customer_id": 7,
        "name": "Asha Rao",
        "email": "asha@example.com",
        "city": "Pune",
        "tier": "gold",
        "updated_at": STAMP,
    },
    "products": {
        "product_id": 5,
        "name": "Pen",
        "category": "books",
        "price": "19.99",
        "updated_at": STAMP,
    },
    "orders": {
        "order_id": 9,
        "customer_id": 7,
        "product_id": 5,
        "quantity": 2,
        "status": "placed",
        "updated_at": STAMP,
    },
}


def check(
    registry: ContractRegistry,
    entity: Entity,
    row: dict[str, Any],
    op: str = "u",
) -> ValidationResult:
    value = make_envelope(entity, op, row, 500, 1_796_810_400_000)
    event = normalise(make_raw_event(f"cdc.public.{entity}", 0, 3, value), "cdc")
    assert event is not None
    return validate_event(event, registry.active(entity), NOW)


def changed(registry: ContractRegistry, entity: Entity, **changes: Any) -> list[tuple[str, Any]]:
    result = check(registry, entity, {**ROWS[entity], **changes})
    return [(v.rule.value, v.column) for v in result.violations]


def test_valid_customer_is_typed(registry: ContractRegistry) -> None:
    result = check(registry, "customers", ROWS["customers"])
    assert result.ok and result.record is not None
    assert result.contract_version == 1
    assert type(result.record["customer_id"]) is int
    assert result.record["updated_at"] == datetime(2026, 12, 9, 10, 0, tzinfo=UTC)
    assert result.record["updated_at"].tzinfo is UTC


def test_valid_product_price_is_a_decimal(registry: ContractRegistry) -> None:
    result = check(registry, "products", ROWS["products"])
    assert result.record is not None
    assert result.record["price"] == Decimal("19.99")
    assert isinstance(result.record["price"], Decimal)


@pytest.mark.parametrize(
    ("entity", "changes", "rule", "column"),
    [
        ("customers", {"customer_id": None}, "PK_INVALID", "customer_id"),
        ("customers", {"customer_id": "7"}, "PK_INVALID", "customer_id"),
        ("orders", {"quantity": "abc"}, "TYPE_MISMATCH", "quantity"),
        ("orders", {"quantity": True}, "TYPE_MISMATCH", "quantity"),
        ("products", {"price": 19.99}, "TYPE_MISMATCH", "price"),
        ("products", {"price": "1.234"}, "TYPE_MISMATCH", "price"),
        ("products", {"price": "NaN"}, "TYPE_MISMATCH", "price"),
        ("products", {"price": "1" + "0" * 40}, "TYPE_MISMATCH", "price"),
        ("customers", {"updated_at": "2026-12-09T10:00:00"}, "TYPE_MISMATCH", "updated_at"),
        ("customers", {"name": 5}, "TYPE_MISMATCH", "name"),
        ("customers", {"tier": None}, "NOT_NULL", "tier"),
        ("customers", {"email": "not-an-email"}, "REGEX", "email"),
        ("customers", {"email": "a@b.com "}, "REGEX", "email"),
        ("customers", {"tier": "platinum"}, "ALLOWED_VALUES", "tier"),
        ("orders", {"quantity": 0}, "MIN", "quantity"),
        ("products", {"price": "-5.00"}, "MIN", "price"),
        ("orders", {"quantity": 101}, "MAX", "quantity"),
        ("customers", {"city": "x" * 101}, "MAX_LENGTH", "city"),
    ],
)
def test_each_row_rule(
    registry: ContractRegistry,
    entity: Entity,
    changes: dict[str, Any],
    rule: str,
    column: str,
) -> None:
    assert changed(registry, entity, **changes) == [(rule, column)]


@pytest.mark.parametrize(
    ("entity", "changes"),
    [
        ("orders", {"quantity": 1}),
        ("orders", {"quantity": 100}),
        ("products", {"price": "0.01"}),
        ("products", {"price": "100000.00"}),
        ("customers", {"city": "x" * 100}),
        ("customers", {"city": None}),
    ],
)
def test_boundaries_pass(
    registry: ContractRegistry, entity: Entity, changes: dict[str, Any]
) -> None:
    assert changed(registry, entity, **changes) == []


@pytest.mark.parametrize(("seconds", "passes"), [(300, True), (301, False)])
def test_not_in_future_tolerance(registry: ContractRegistry, seconds: int, passes: bool) -> None:
    stamp = isoformat_z(NOW + timedelta(seconds=seconds))
    expected = [] if passes else [("NOT_IN_FUTURE", "updated_at")]
    assert changed(registry, "customers", updated_at=stamp) == expected


def test_unknown_and_missing_columns_are_schema_violations(registry: ContractRegistry) -> None:
    row = {**ROWS["customers"], "loyalty_points": 10}
    del row["city"]
    result = check(registry, "customers", row)
    assert [(v.rule, v.level, v.column) for v in result.violations] == [
        (Rule.UNKNOWN_COLUMN, "SCHEMA", "loyalty_points"),
        (Rule.MISSING_COLUMN, "SCHEMA", "city"),
    ]
    assert result.has_schema_violation and result.record is None


def test_ignored_column_is_dropped(registry: ContractRegistry) -> None:
    fixtures = Path(__file__).resolve().parents[1] / "fixtures" / "contracts"
    contract = load_contract(fixtures / "compat_v2_ignored_column" / "customers" / "v2.yaml")
    value = make_envelope("customers", "u", {**ROWS["customers"], "loyalty_points": 3}, 1, 1)
    event = normalise(make_raw_event("cdc.public.customers", 0, 0, value), "cdc")
    assert event is not None
    result = validate_event(event, contract, NOW)
    assert result.ok and result.record is not None
    assert "loyalty_points" not in result.record
    assert result.contract_version == 2


def test_violations_accumulate(registry: ContractRegistry) -> None:
    found = changed(registry, "customers", name=None, email="x" * 330, tier="platinum")
    assert found == [
        ("NOT_NULL", "name"),
        ("REGEX", "email"),
        ("MAX_LENGTH", "email"),
        ("ALLOWED_VALUES", "tier"),
    ]


def test_delete_validates_only_the_key(registry: ContractRegistry) -> None:
    junk = {"customer_id": 7, "tier": "platinum", "loyalty_points": 1}
    result = check(registry, "customers", junk, op="d")
    assert result.ok and result.record == {"customer_id": 7}
    for row in ({}, {"customer_id": None}, {"customer_id": "7"}):
        bad = check(registry, "customers", row, op="d")
        assert [v.rule for v in bad.violations] == [Rule.PK_INVALID]


@pytest.mark.parametrize(
    ("value", "column_type", "expected"),
    [
        (5, "integer", 5),
        ("x", "string", "x"),
        (False, "boolean", False),
        (7, "decimal", Decimal("7.00")),
        ("19.9", "decimal", Decimal("19.90")),
        ("2026-12-09T15:30:00+05:30", "timestamp", datetime(2026, 12, 9, 10, 0, tzinfo=UTC)),
    ],
)
def test_coerce_value(value: Any, column_type: ColumnType, expected: Any) -> None:
    result = coerce_value(value, column_type)
    assert result == expected and type(result) is type(expected)


@pytest.mark.parametrize(
    ("value", "column_type"),
    [
        (True, "integer"),
        (5.0, "integer"),
        (2**63, "integer"),
        (1, "boolean"),
        ("abc", "decimal"),
        (True, "decimal"),
        (1796810400, "timestamp"),
        ("0001-01-01T00:00:00+05:00", "timestamp"),
    ],
)
def test_coerce_value_rejects(value: Any, column_type: ColumnType) -> None:
    with pytest.raises(ValueError):
        coerce_value(value, column_type)


@pytest.mark.parametrize("path", sorted(FIXTURES.glob("*.json")), ids=lambda p: p.stem)
def test_real_fixtures_validate_cleanly(registry: ContractRegistry, path: Path) -> None:
    entity = path.stem.split("_")[0]
    raw = make_raw_event(f"cdc.public.{entity}", 0, 0, path.read_text())
    event = normalise(raw, "cdc")
    assert event is not None
    result = validate_event(event, registry.active(event.entity), event.source_ts)
    assert result.violations == ()


def wire(values: dict[str, Any]) -> dict[str, Any]:
    """Generator values as Debezium sends them."""
    return {
        name: str(value)
        if isinstance(value, Decimal)
        else isoformat_z(value)
        if isinstance(value, datetime)
        else value
        for name, value in values.items()
    }


@pytest.mark.parametrize(
    ("entity", "kind"),
    [(entity, kind) for entity, kinds in BAD_KINDS_BY_ENTITY.items() for kind in kinds],
)
def test_every_generator_bad_value_is_caught(
    registry: ContractRegistry, entity: Entity, kind: BadKind
) -> None:
    expected = {
        "invalid_email": "REGEX",
        "bad_tier": "ALLOWED_VALUES",
        "null_name": "NOT_NULL",
        "future_updated_at": "NOT_IN_FUTURE",
        "negative_price": "MIN",
        "bad_category": "ALLOWED_VALUES",
        "zero_quantity": "MIN",
        "bad_status": "ALLOWED_VALUES",
    }
    bad = wire(make_bad_values(entity, kind, random.Random(1), NOW))
    assert [rule for rule, _ in changed(registry, entity, **bad)] == [expected[kind]]


def test_generator_good_values_pass(registry: ContractRegistry) -> None:
    rng = random.Random(3)
    for _ in range(300):
        assert changed(registry, "customers", **wire(new_customer_values(rng))) == []
        assert changed(registry, "products", **wire(new_product_values(rng))) == []
        assert changed(registry, "orders", **wire(new_order_values(rng, 900_000_001, 5))) == []


@pytest.mark.parametrize("entity", ["customers", "products", "orders"])
def test_staging_row_has_exactly_the_table_columns(
    registry: ContractRegistry, entity: Entity
) -> None:
    result = check(registry, entity, ROWS[entity])
    row = to_staging_row(result, "b_x", NOW)
    assert tuple(row) == TABLES[STAGING_TABLES[entity]].column_names
    assert (row["batch_id"], row["kafka_offset"], row["source_op"]) == ("b_x", 3, "u")
    assert row["source_lsn"] == 500 and row["is_snapshot"] is False
    assert row["event_ts"] == row["source_ts"] == result.event.source_ts
    assert row["staged_at"] == NOW and row["contract_version"] == 1


def test_staging_row_of_a_snapshot_and_a_delete(registry: ContractRegistry) -> None:
    snapshot = to_staging_row(check(registry, "customers", ROWS["customers"], "r"), "b_x", NOW)
    assert snapshot["event_ts"] == datetime(2026, 12, 9, 10, 0, tzinfo=UTC)
    assert snapshot["is_snapshot"] is True
    deleted = to_staging_row(check(registry, "customers", ROWS["customers"], "d"), "b_x", NOW)
    assert deleted["customer_id"] == 7
    assert all(deleted[c] is None for c in ("name", "email", "city", "tier", "updated_at"))


def test_invalid_result_cannot_be_staged(registry: ContractRegistry) -> None:
    bad = check(registry, "orders", {**ROWS["orders"], "quantity": 0})
    with pytest.raises(ValueError):
        to_staging_row(bad, "b_x", NOW)


def test_quarantine_row(registry: ContractRegistry) -> None:
    bad = check(registry, "orders", {**ROWS["orders"], "quantity": 0, "status": "lost", "x": 1})
    row = to_quarantine_row(bad, "b_x", NOW)
    assert tuple(row) == TABLES["quarantine_events"].column_names
    assert row["violation_rules"] == "ALLOWED_VALUES,MIN,UNKNOWN_COLUMN"
    assert [v["column"] for v in json.loads(row["violations"])] == ["x", "quantity", "status"]
    assert (row["entity"], row["primary_key_value"], row["source_lsn"]) == ("orders", "9", 500)
    assert row["message_value"] == bad.event.message_value


@pytest.mark.parametrize("entity", ["customers", None])
def test_envelope_quarantine_row(entity: Entity | None) -> None:
    raw = make_raw_event("cdc.public.customers", 2, 8, "{broken")
    row = envelope_quarantine_row(raw, entity, EnvelopeError("invalid JSON"), NOW)
    assert tuple(row) == TABLES["quarantine_events"].column_names
    assert row["violation_rules"] == "ENVELOPE_INVALID"
    assert (row["entity"], row["kafka_offset"], row["message_value"]) == (entity, 8, "{broken")
    assert row["source_lsn"] is None and row["contract_version"] is None
