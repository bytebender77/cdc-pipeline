from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest
from builders import make_envelope, make_raw_event

from cdc_pipeline.contracts import ContractRegistry, validate_event
from cdc_pipeline.contracts.models import QualitySpec
from cdc_pipeline.envelope import normalise
from cdc_pipeline.quality.gates import (
    alert_failures,
    apply_overrides,
    blocking_failures,
    gate_delete_ratio,
    gate_missing_columns,
    gate_quarantine_rate,
    gate_source_lag,
    gate_unknown_columns,
    gate_volume_spike,
)
from cdc_pipeline.types import GateResult, ValidationResult

NOW = datetime(2026, 12, 9, 10, 15, tzinfo=UTC)
QUALITY = QualitySpec(
    max_quarantine_rate=0.05, max_delete_ratio=0.5, min_events_for_ratio_checks=20
)
ORDER = {
    "order_id": 1,
    "customer_id": 1,
    "product_id": 1,
    "quantity": 1,
    "status": "placed",
    "updated_at": "2026-12-09T09:00:00Z",
}


def result(registry: ContractRegistry, row: dict[str, object], offset: int) -> ValidationResult:
    value = make_envelope("orders", "c", row, lsn=offset, ts_ms=1_796_806_800_000)
    event = normalise(make_raw_event("cdc.public.orders", 0, offset, value), "cdc")
    assert event is not None
    return validate_event(event, registry.active("orders"), NOW)


def test_schema_gates(registry: ContractRegistry) -> None:
    good = result(registry, ORDER, 0)
    extra = result(registry, {**ORDER, "coupon": "x", "channel": "web"}, 1)
    short = result(registry, {k: v for k, v in ORDER.items() if k != "status"}, 2)
    bad_value = result(registry, {**ORDER, "quantity": 0}, 3)  # a row problem, not schema

    for gate in (gate_unknown_columns, gate_missing_columns):
        passed = gate([good, bad_value])
        assert passed.passed and passed.observed == 0 and passed.entity is None
        assert gate([]).passed

    unknown = gate_unknown_columns([good, extra, short])
    assert (unknown.gate_id, unknown.action, unknown.passed) == ("G2", "BLOCK", False)
    assert (unknown.observed, unknown.entity) == (1.0, "orders")  # events, not columns
    assert "orders.channel, orders.coupon" in unknown.message

    missing = gate_missing_columns([good, extra, short])
    assert (missing.gate_id, missing.passed, missing.observed) == ("G3", False, 1.0)
    assert "orders.status" in missing.message


@pytest.mark.parametrize(
    ("staged", "quarantined", "passed"),
    [(20, 0, True), (19, 1, True), (18, 2, False), (0, 20, False)],  # the limit is 1 in 20
)
def test_quarantine_rate(staged: int, quarantined: int, passed: bool) -> None:
    gate = gate_quarantine_rate("orders", staged, quarantined, QUALITY)
    assert (gate.gate_id, gate.action, gate.entity) == ("G8", "BLOCK", "orders")
    assert gate.passed is passed
    assert gate.observed == quarantined / (staged + quarantined)
    assert gate.threshold == 0.05


@pytest.mark.parametrize(
    ("deletes", "staged", "passed"),
    [(9, 20, True), (10, 20, True), (11, 20, False), (20, 20, False)],
)
def test_delete_ratio(deletes: int, staged: int, passed: bool) -> None:
    gate = gate_delete_ratio("products", deletes, staged, QUALITY)
    assert (gate.gate_id, gate.action, gate.entity) == ("G9", "BLOCK", "products")
    assert gate.passed is passed
    assert gate.observed == deletes / staged


def test_ratio_gates_ignore_small_batches() -> None:
    for gate in (
        gate_quarantine_rate("orders", 0, 19, QUALITY),
        gate_delete_ratio("orders", 19, 19, QUALITY),
    ):
        assert gate.passed and gate.message == "below minimum events"
    nothing = gate_quarantine_rate("orders", 0, 0, QualitySpec(0.05, 0.5, 0))
    assert nothing.passed and nothing.observed is None
    assert not gate_quarantine_rate("orders", 0, 20, QUALITY).passed


@pytest.mark.parametrize(("total", "passed"), [(999, True), (1000, True), (1001, False)])
def test_volume_spike(total: int, passed: bool) -> None:
    gate = gate_volume_spike(total, [90, 100, 110], factor=10, min_history=3)
    assert (gate.gate_id, gate.action, gate.passed) == ("G10", "ALERT", passed)
    assert (gate.observed, gate.threshold) == (total, 1000)


def test_volume_spike_needs_history() -> None:
    for history, minimum in (([1, 1], 3), ([], 0)):
        gate = gate_volume_spike(10_000, history, factor=10, min_history=minimum)
        assert gate.passed and gate.threshold is None


@pytest.mark.parametrize(("seconds", "passed"), [(899, True), (900, True), (901, False)])
def test_source_lag(seconds: int, passed: bool) -> None:
    gate = gate_source_lag(NOW - timedelta(seconds=seconds), NOW, max_minutes=15)
    assert (gate.gate_id, gate.action, gate.passed) == ("G14", "ALERT", passed)
    assert gate.observed == seconds / 60


def test_source_lag_without_events() -> None:
    gate = gate_source_lag(None, NOW, max_minutes=15)
    assert gate.passed and gate.observed is None


def test_override_turns_a_failed_block_into_an_alert() -> None:
    failed = gate_delete_ratio("orders", 20, 20, QUALITY)
    fine = gate_quarantine_rate("orders", 20, 0, QUALITY)
    gates = [failed, fine]
    assert blocking_failures(gates) == [failed] and alert_failures(gates) == []

    overridden = apply_overrides(gates, frozenset({"G8", "G9"}))
    assert (overridden[0].action, overridden[0].overridden, overridden[0].passed) == (
        "ALERT",
        True,
        False,
    )
    assert overridden[1] == fine  # a passing gate is not marked
    assert blocking_failures(overridden) == []
    assert alert_failures(overridden) == [overridden[0]]
    assert apply_overrides(gates, frozenset()) == gates
    assert apply_overrides(gates, frozenset({"G8"})) == gates
    assert json.dumps(overridden[0].to_dict())


@pytest.mark.parametrize("gate_id", ["G2", "G3", "G11", "G12", "P1", "g9"])
def test_other_gates_cannot_be_overridden(gate_id: str) -> None:
    gate = GateResult(gate_id, "x", "BLOCK", False, None, None, None, "")
    with pytest.raises(ValueError, match="cannot override"):
        apply_overrides([gate], frozenset({gate_id}))
