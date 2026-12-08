"""The batch state machine (DESIGN §2.3). Statuses record progress, not errors."""

from __future__ import annotations

from collections.abc import Iterable

from cdc_pipeline.errors import BatchStateError, EmptyBatchSignal
from cdc_pipeline.types import BatchRecord, BatchStatus

_S = BatchStatus

TERMINAL_STATUSES: frozenset[BatchStatus] = frozenset(
    {_S.COMMITTED, _S.EMPTY, _S.BLOCKED, _S.ABANDONED}
)
IN_FLIGHT_STATUSES: frozenset[BatchStatus] = frozenset(
    {_S.STARTED, _S.EXTRACTED, _S.STAGED, _S.AUDITED}
)
ALLOWED_TRANSITIONS: dict[BatchStatus, frozenset[BatchStatus]] = {
    _S.STARTED: frozenset({_S.EXTRACTED, _S.BLOCKED, _S.ABANDONED}),
    _S.EXTRACTED: frozenset({_S.STAGED, _S.BLOCKED, _S.ABANDONED}),
    _S.STAGED: frozenset({_S.AUDITED, _S.BLOCKED, _S.ABANDONED}),
    _S.AUDITED: frozenset({_S.PUBLISHED, _S.BLOCKED, _S.ABANDONED}),
    _S.PUBLISHED: frozenset({_S.COMMITTED}),
    **{status: frozenset() for status in TERMINAL_STATUSES},
}


def assert_transition(current: BatchStatus, new: BatchStatus) -> None:
    """Moving to the same status is a re-run and always allowed."""
    if new != current and new not in ALLOWED_TRANSITIONS[current]:
        raise BatchStateError(f"a batch cannot move from {current} to {new}")


def require_status(batch: BatchRecord, allowed: Iterable[BatchStatus]) -> None:
    accepted = tuple(allowed)
    if batch.status in accepted:
        return
    if batch.status is BatchStatus.EMPTY:
        raise EmptyBatchSignal(f"batch {batch.batch_id} is empty; nothing to do")
    expected = ", ".join(sorted(accepted))
    raise BatchStateError(
        f"batch {batch.batch_id} is {batch.status}; this step needs one of: {expected}"
    )
