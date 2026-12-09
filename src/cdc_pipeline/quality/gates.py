"""Batch gates (docs/DESIGN.md §8). Pure functions: counts in, GateResult out.

A ratio or lag exactly at its threshold passes; only going over it fails.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace
from datetime import datetime

from cdc_pipeline.contracts.models import QualitySpec
from cdc_pipeline.types import Entity, GateResult, Rule, ValidationResult

OVERRIDABLE_GATES: frozenset[str] = frozenset({"G8", "G9"})


def _schema_gate(
    gate_id: str, name: str, rule: Rule, results: Sequence[ValidationResult]
) -> GateResult:
    found = [
        (result, violation.column)
        for result in results
        for violation in result.violations
        if violation.rule is rule
    ]
    events = {
        (r.event.kafka_topic, r.event.kafka_partition, r.event.kafka_offset) for r, _ in found
    }
    entities = {result.event.entity for result, _ in found}
    columns = sorted({f"{result.event.entity}.{column}" for result, column in found})
    message = "no schema violations"
    if found:
        message = f"{rule.value} in {len(events)} event(s): {', '.join(columns)}"
    return GateResult(
        gate_id=gate_id,
        name=name,
        action="BLOCK",
        passed=not found,
        entity=next(iter(entities)) if len(entities) == 1 else None,
        observed=float(len(events)),
        threshold=0.0,
        message=message,
    )


def gate_unknown_columns(results: Sequence[ValidationResult]) -> GateResult:
    """G2: the source has a column the contract does not know."""
    return _schema_gate("G2", "unknown_columns", Rule.UNKNOWN_COLUMN, results)


def gate_missing_columns(results: Sequence[ValidationResult]) -> GateResult:
    """G3: a contract column is gone from the source."""
    return _schema_gate("G3", "missing_columns", Rule.MISSING_COLUMN, results)


def _ratio_gate(
    gate_id: str,
    name: str,
    entity: Entity,
    part: int,
    total: int,
    limit: float,
    minimum: int,
    what: str,
) -> GateResult:
    observed = part / total if total else None
    if observed is None or total < minimum:
        passed, message = True, "below minimum events"
    else:
        passed, message = observed <= limit, f"{part} of {total} {entity} events {what}"
    return GateResult(gate_id, name, "BLOCK", passed, entity, observed, limit, message)


def gate_quarantine_rate(
    entity: Entity, staged: int, quarantined: int, quality: QualitySpec
) -> GateResult:
    """G8: so many bad rows that the problem is probably not the rows."""
    return _ratio_gate(
        "G8",
        "quarantine_rate",
        entity,
        quarantined,
        staged + quarantined,
        quality.max_quarantine_rate,
        quality.min_events_for_ratio_checks,
        "were quarantined",
    )


def gate_delete_ratio(
    entity: Entity, deletes: int, staged: int, quality: QualitySpec
) -> GateResult:
    """G9: a mass delete, such as a DELETE without WHERE at the source."""
    return _ratio_gate(
        "G9",
        "delete_ratio",
        entity,
        deletes,
        staged,
        quality.max_delete_ratio,
        quality.min_events_for_ratio_checks,
        "are deletes",
    )


def gate_volume_spike(
    events_total: int, history: Sequence[int], factor: float, min_history: int
) -> GateResult:
    """G10: far more events than usual. `history` holds earlier batches' totals."""
    threshold = None
    passed, message = True, "not enough history"
    if history and len(history) >= min_history:
        threshold = factor * sum(history) / len(history)
        passed = events_total <= threshold
        message = f"{events_total} events; the limit from recent batches is {threshold:.0f}"
    return GateResult(
        "G10", "volume_spike", "ALERT", passed, None, float(events_total), threshold, message
    )


def gate_source_lag(max_source_ts: datetime | None, now: datetime, max_minutes: int) -> GateResult:
    """G14: the newest change in this batch is old."""
    lag = None
    passed, message = True, "no staged events"
    if max_source_ts is not None:
        lag = (now - max_source_ts).total_seconds() / 60
        passed = lag <= max_minutes
        message = f"newest change is {lag:.1f} minutes old"
    return GateResult("G14", "source_lag", "ALERT", passed, None, lag, float(max_minutes), message)


def apply_overrides(results: Sequence[GateResult], allowed: frozenset[str]) -> list[GateResult]:
    """Break-glass: turn the allowed failed gates into recorded alerts (DESIGN §8.4)."""
    refused = sorted(allowed - OVERRIDABLE_GATES)
    if refused:
        raise ValueError(
            f"cannot override {', '.join(refused)}; "
            f"only {', '.join(sorted(OVERRIDABLE_GATES))} can be"
        )
    return [
        replace(result, action="ALERT", overridden=True)
        if result.gate_id in allowed and result.action == "BLOCK" and not result.passed
        else result
        for result in results
    ]


def blocking_failures(results: Sequence[GateResult]) -> list[GateResult]:
    return [r for r in results if r.action == "BLOCK" and not r.passed]


def alert_failures(results: Sequence[GateResult]) -> list[GateResult]:
    return [r for r in results if r.action == "ALERT" and not r.passed]
