"""Reading and writing `batch_metadata`, one row per batch."""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from datetime import datetime
from typing import Any

from cdc_pipeline.errors import BatchNotFoundError
from cdc_pipeline.pipeline.state import TERMINAL_STATUSES, assert_transition
from cdc_pipeline.types import BatchRecord, BatchStatus
from cdc_pipeline.warehouse.base import WarehouseAdapter
from cdc_pipeline.warehouse.schema import TABLES

JSON_COLUMNS = ("offset_ranges", "contract_versions", "gate_results", "step_durations_ms")
_UPDATABLE = frozenset(TABLES["batch_metadata"].column_names) - {
    "batch_id",
    "status",
    "updated_at",
}
_SELECT = "SELECT * FROM {batch_metadata}"


def _to_json(value: Any) -> Any:
    if isinstance(value, Mapping):
        return dict(value)
    return value.to_dict()  # OffsetRange, GateResult


def _encode(column: str, value: Any) -> Any:
    if column in JSON_COLUMNS and value is not None:
        return json.dumps(value, sort_keys=True, default=_to_json)
    return value


class BatchStore:
    def __init__(self, wh: WarehouseAdapter) -> None:
        self._wh = wh

    def create(self, record: BatchRecord) -> None:
        self._wh.insert_rows("batch_metadata", [record.to_row()])

    def get(self, batch_id: str) -> BatchRecord:
        found = self._select("WHERE batch_id = @batch_id", {"batch_id": batch_id})
        if not found:
            raise BatchNotFoundError(f"no batch {batch_id}")
        return found[0]

    def update(
        self,
        batch_id: str,
        *,
        now: datetime,
        status: BatchStatus | None = None,
        **fields: Any,
    ) -> BatchRecord:
        unknown = set(fields) - _UPDATABLE
        if unknown:
            raise ValueError(f"cannot update batch_metadata columns: {sorted(unknown)}")
        current = self.get(batch_id).status
        changes = {name: _encode(name, value) for name, value in fields.items()}
        changes["updated_at"] = now
        if status is not None and status != current:
            assert_transition(current, status)
            changes["status"] = status.value
            if status in TERMINAL_STATUSES:
                changes.setdefault("finished_at", now)
        # Parameters may not be None, so a NULL is written into the SQL itself.
        assignments = ", ".join(
            f"{name} = NULL" if value is None else f"{name} = @{name}"
            for name, value in changes.items()
        )
        params = {name: value for name, value in changes.items() if value is not None}
        self._wh.execute(
            f"UPDATE {{batch_metadata}} SET {assignments} WHERE batch_id = @batch_id",
            {**params, "batch_id": batch_id},
        )
        return self.get(batch_id)

    def add_step_duration(self, batch_id: str, step: str, duration_ms: int, now: datetime) -> None:
        durations = {**self.get(batch_id).step_durations_ms, step: duration_ms}
        self.update(batch_id, now=now, step_durations_ms=durations)

    def list_by_status(self, statuses: Iterable[BatchStatus]) -> list[BatchRecord]:
        wanted = _status_filter(statuses)
        if wanted is None:
            return []
        where, params = wanted
        return self._select(f"{where} ORDER BY started_at, batch_id", params)

    def recent(
        self, limit: int, statuses: Iterable[BatchStatus] | None = None
    ) -> list[BatchRecord]:
        """Newest first."""
        where = ""
        params: dict[str, Any] = {}
        if statuses is not None:
            wanted = _status_filter(statuses)
            if wanted is None:
                return []
            where, params = wanted
        return self._select(
            f"{where} ORDER BY started_at DESC, batch_id DESC LIMIT @row_limit",
            {**params, "row_limit": limit},
        )

    def latest_success(self) -> BatchRecord | None:
        wanted = _status_filter((BatchStatus.COMMITTED, BatchStatus.EMPTY))
        assert wanted is not None
        where, params = wanted
        found = self._select(f"{where} ORDER BY finished_at DESC, batch_id DESC LIMIT 1", params)
        return found[0] if found else None

    def _select(self, rest: str, params: Mapping[str, Any]) -> list[BatchRecord]:
        sql = f"{_SELECT} {rest}"
        return [BatchRecord.from_row(row) for row in self._wh.query(sql, params)]


def _status_filter(statuses: Iterable[BatchStatus]) -> tuple[str, dict[str, Any]] | None:
    """A WHERE clause with one parameter per status; None if there is nothing to match."""
    params: dict[str, Any] = {f"status_{i}": s.value for i, s in enumerate(statuses)}
    if not params:
        return None
    names = ", ".join(f"@{name}" for name in params)
    return f"WHERE status IN ({names})", params
