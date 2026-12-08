from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from cdc_pipeline.errors import BatchNotFoundError, BatchStateError
from cdc_pipeline.pipeline.batch_store import BatchStore
from cdc_pipeline.types import BatchRecord, BatchStatus, GateResult, OffsetRange
from cdc_pipeline.warehouse.duckdb_adapter import DuckDBWarehouse

S = BatchStatus
T0 = datetime(2026, 12, 9, 10, 0, 0, tzinfo=UTC)


def at(minutes: int) -> datetime:
    return T0 + timedelta(minutes=minutes)


def record(number: int, status: BatchStatus = S.STARTED, **changes: object) -> BatchRecord:
    base = BatchRecord(
        batch_id=f"b_20261209T10{number:02d}00_aaaaaa",
        status=status,
        triggered_by="test",
        started_at=at(number),
        updated_at=at(number),
        finished_at=None,
        published_at=None,
        committed_at=None,
        offset_ranges=(OffsetRange("cdc.public.orders", 0, 3, 8),),
        contract_versions=None,
        events_total=None,
        events_skipped=None,
        events_staged=None,
        events_quarantined=None,
        events_applied=None,
        events_noop=None,
        max_source_ts=None,
        gate_results=(),
        step_durations_ms={},
        error_message=None,
    )
    return replace(base, **changes)  # type: ignore[arg-type]


@pytest.fixture
def store(duckdb_wh: DuckDBWarehouse) -> BatchStore:
    return BatchStore(duckdb_wh)


def test_create_and_get(store: BatchStore) -> None:
    created = record(1)
    store.create(created)
    assert store.get(created.batch_id) == created


def test_unknown_batch(store: BatchStore) -> None:
    with pytest.raises(BatchNotFoundError):
        store.get("b_20261209T100000_ffffff")
    with pytest.raises(BatchNotFoundError):
        store.update("b_20261209T100000_ffffff", now=T0, status=S.EXTRACTED)
    with pytest.raises(BatchNotFoundError):
        store.add_step_duration("b_20261209T100000_ffffff", "extract", 1, T0)


def test_update_round_trip(store: BatchStore) -> None:
    batch_id = record(1).batch_id
    store.create(record(1))
    gate = GateResult("G8", "quarantine_rate", "BLOCK", False, "orders", 0.5, 0.05, "too many")
    updated = store.update(
        batch_id,
        now=at(2),
        status=S.EXTRACTED,
        events_total=5,
        contract_versions={"orders": 1},
        gate_results=[gate],
        max_source_ts=at(1),
        error_message="it's {odd} @text",
    )
    assert updated == store.get(batch_id)
    assert (updated.status, updated.updated_at, updated.finished_at) == (S.EXTRACTED, at(2), None)
    assert updated.events_total == 5
    assert updated.contract_versions == {"orders": 1}
    assert updated.gate_results == (gate,)
    assert updated.max_source_ts == at(1)
    assert updated.error_message == "it's {odd} @text"
    cleared = store.update(batch_id, now=at(3), error_message=None, contract_versions=None)
    assert (cleared.error_message, cleared.contract_versions) == (None, None)
    assert cleared.status is S.EXTRACTED


@pytest.mark.parametrize("status", [S.BLOCKED, S.ABANDONED])
def test_finished_at_is_set_on_a_terminal_status(store: BatchStore, status: BatchStatus) -> None:
    batch_id = record(1).batch_id
    store.create(record(1))
    assert store.update(batch_id, now=at(5), status=status).finished_at == at(5)
    again = store.update(batch_id, now=at(9), status=status)  # a re-run keeps the first time
    assert (again.finished_at, again.updated_at) == (at(5), at(9))


def test_update_refuses_bad_changes(store: BatchStore) -> None:
    batch_id = record(1).batch_id
    store.create(record(1))
    with pytest.raises(BatchStateError):
        store.update(batch_id, now=at(2), status=S.COMMITTED)
    for fields in ({"colour": "red"}, {"updated_at": T0}):
        with pytest.raises(ValueError):
            store.update(batch_id, now=at(2), **fields)
    assert store.get(batch_id) == record(1)


def test_add_step_duration_merges(store: BatchStore) -> None:
    batch_id = record(1).batch_id
    store.create(record(1))
    store.add_step_duration(batch_id, "start_batch", 5, at(2))
    store.add_step_duration(batch_id, "extract", 812, at(3))
    store.add_step_duration(batch_id, "extract", 900, at(4))  # a retry replaces its own entry
    assert store.get(batch_id).step_durations_ms == {"start_batch": 5, "extract": 900}


def ids(records: list[BatchRecord]) -> list[str]:
    return [r.batch_id[13:15] for r in records]  # the minute, e.g. "01"


def test_list_by_status_and_recent(store: BatchStore) -> None:
    for number, status in ((3, S.STARTED), (1, S.PUBLISHED), (2, S.STARTED), (4, S.EMPTY)):
        store.create(record(number, status))
    assert ids(store.list_by_status([S.STARTED, S.PUBLISHED])) == ["01", "02", "03"]
    assert ids(store.list_by_status({S.STARTED})) == ["02", "03"]
    assert store.list_by_status([]) == []
    assert ids(store.recent(2)) == ["04", "03"]
    assert ids(store.recent(10, [S.STARTED])) == ["03", "02"]
    assert store.recent(10, []) == []


def test_latest_success(store: BatchStore) -> None:
    assert store.latest_success() is None
    store.create(record(1, S.COMMITTED, finished_at=at(30)))  # started first, finished last
    store.create(record(2, S.EMPTY, finished_at=at(10)))
    store.create(record(3, S.BLOCKED, finished_at=at(40)))
    latest = store.latest_success()
    assert latest is not None and latest.batch_id == record(1).batch_id
