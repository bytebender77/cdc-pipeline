from __future__ import annotations

from itertools import product

import pytest

from cdc_pipeline.errors import BatchStateError, EmptyBatchSignal
from cdc_pipeline.pipeline.state import (
    ALLOWED_TRANSITIONS,
    IN_FLIGHT_STATUSES,
    TERMINAL_STATUSES,
    assert_transition,
    require_status,
)
from cdc_pipeline.types import BatchRecord, BatchStatus

S = BatchStatus

# DESIGN §2.3, written out again so a slip in the table is caught.
ALLOWED = {
    (S.STARTED, S.EXTRACTED),
    (S.EXTRACTED, S.STAGED),
    (S.STAGED, S.AUDITED),
    (S.AUDITED, S.PUBLISHED),
    (S.PUBLISHED, S.COMMITTED),
    *((s, S.BLOCKED) for s in (S.STARTED, S.EXTRACTED, S.STAGED, S.AUDITED)),
    *((s, S.ABANDONED) for s in (S.STARTED, S.EXTRACTED, S.STAGED, S.AUDITED)),
}


@pytest.mark.parametrize(("current", "new"), list(product(S, S)))
def test_every_transition(current: BatchStatus, new: BatchStatus) -> None:
    if current == new or (current, new) in ALLOWED:
        assert_transition(current, new)
    else:
        with pytest.raises(BatchStateError):
            assert_transition(current, new)


def test_status_groups() -> None:
    assert {S.COMMITTED, S.EMPTY, S.BLOCKED, S.ABANDONED} == TERMINAL_STATUSES
    assert {S.STARTED, S.EXTRACTED, S.STAGED, S.AUDITED} == IN_FLIGHT_STATUSES
    assert set(ALLOWED_TRANSITIONS) == set(S)
    assert all(not ALLOWED_TRANSITIONS[s] for s in TERMINAL_STATUSES)


def batch(status: BatchStatus) -> BatchRecord:
    record = BatchRecord.__new__(BatchRecord)
    object.__setattr__(record, "batch_id", "b_20261209T101500_3fa9c2")
    object.__setattr__(record, "status", status)
    return record


def test_require_status() -> None:
    require_status(batch(S.STARTED), [S.STARTED, S.EXTRACTED])
    require_status(batch(S.EMPTY), [S.EMPTY])
    with pytest.raises(EmptyBatchSignal):
        require_status(batch(S.EMPTY), [S.STARTED])
    with pytest.raises(BatchStateError, match="ABANDONED"):
        require_status(batch(S.ABANDONED), [S.STARTED])
