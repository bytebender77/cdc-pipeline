from __future__ import annotations

import pytest

from cdc_pipeline import errors
from cdc_pipeline.types import GateResult

GATE = GateResult("G2", "unknown_columns", "BLOCK", False, None, 1.0, 0.0, "drift")


@pytest.mark.parametrize(
    ("exc", "code"),
    [
        (errors.ConfigError("x"), 2),
        (errors.ContractError("x"), 2),
        (errors.GateBlockedError("b", [GATE]), 3),
        (errors.BatchStateError("x"), 4),
        (errors.BatchNotFoundError("x"), 4),
        (errors.EmptyBatchSignal("x"), 99),
        (errors.KafkaIOError("x"), 1),
        (errors.ExtractTimeoutError("x"), 1),  # inherits from KafkaIOError
        (errors.InvariantViolationError(["P1_customer"]), 1),
        (errors.ConnectorError("x"), 1),
        (RuntimeError("x"), 1),
    ],
)
def test_exit_code_for(exc: BaseException, code: int) -> None:
    assert errors.exit_code_for(exc) == code


def test_gate_blocked_error_carries_failures() -> None:
    exc = errors.GateBlockedError("b_1", [GATE])
    assert exc.batch_id == "b_1"
    assert exc.failures == (GATE,)
    assert "G2" in str(exc)


def test_invariant_violation_carries_check_ids() -> None:
    assert errors.InvariantViolationError(["A", "B"]).check_ids == ("A", "B")
