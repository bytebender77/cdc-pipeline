"""DuckDB warehouse: one file, one writer (docs/DESIGN.md §13.2).

Timestamps are stored naive in UTC; callers only ever see aware UTC datetimes.
"""

from __future__ import annotations

import re
import time
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb

from cdc_pipeline.errors import InvariantViolationError, WarehouseError, WarehouseLockedError
from cdc_pipeline.timeutil import from_naive_utc, to_naive_utc
from cdc_pipeline.types import ChangeSet, InvariantCheck
from cdc_pipeline.warehouse.base import WarehouseAdapter
from cdc_pipeline.warehouse.schema import TABLES, duckdb_ddl
from cdc_pipeline.warehouse.sql_templates import param_names

_PARAM_TYPES = (int, str, bool, Decimal, datetime, date)
_COUNTED = (
    duckdb.StatementType.INSERT,
    duckdb.StatementType.UPDATE,
    duckdb.StatementType.DELETE,
)


def _to_db(value: Any) -> Any:
    return to_naive_utc(value) if isinstance(value, datetime) else value


def _from_db(value: Any) -> Any:
    if not isinstance(value, datetime):
        return value
    return from_naive_utc(value) if value.tzinfo is None else value.astimezone(UTC)


def _prepare(sql: str, params: Mapping[str, Any]) -> tuple[str, dict[str, Any] | None]:
    """Rewrite `@name` to `$name` and keep only the parameters this statement uses.

    Only supplied names are rewritten, so an `@` inside a literal stays as it is.
    """
    used = sorted(param_names(sql) & set(params))
    bound: dict[str, Any] = {}
    for name in used:
        if not isinstance(params[name], _PARAM_TYPES):
            raise ValueError(f"parameter @{name} has unsupported value {params[name]!r}")
        bound[name] = _to_db(params[name])
        sql = re.sub(rf"@{name}\b", f"${name}", sql)
    return sql, bound or None


def _columns_of(table: str) -> tuple[str, ...]:
    if table not in TABLES:
        raise ValueError(f"unknown table: {table!r}")
    return TABLES[table].column_names


def _connect(path: str, read_only: bool, lock_timeout_s: float) -> duckdb.DuckDBPyConnection:
    deadline = time.monotonic() + lock_timeout_s
    while True:
        try:
            return duckdb.connect(path, read_only=read_only)
        except duckdb.IOException as exc:
            if "could not set lock" not in str(exc).lower():
                raise WarehouseError(f"cannot open {path}: {exc}") from exc
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise WarehouseLockedError(
                    f"{path} stayed locked for {lock_timeout_s:g} s: {exc}"
                ) from exc
            time.sleep(min(1.0, remaining))
        except duckdb.Error as exc:
            raise WarehouseError(f"cannot open {path}: {exc}") from exc


class DuckDBWarehouse(WarehouseAdapter):
    backend = "duckdb"

    def __init__(
        self, path: Path | str, read_only: bool = False, lock_timeout_s: float = 30.0
    ) -> None:
        if str(path) != ":memory:":
            if read_only and not Path(path).exists():
                raise WarehouseError(f"{path} does not exist; run `cdc init-warehouse` first")
            if not read_only:
                Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._db = _connect(str(path), read_only, lock_timeout_s)

    def qualify(self, table: str) -> str:
        return table

    def close(self) -> None:
        self._db.close()

    def create_tables(self) -> None:
        with self._errors():
            for table in TABLES.values():
                self._db.execute(duckdb_ddl(table))

    def execute(self, template: str, params: Mapping[str, Any] | None = None) -> int:
        sql = self.render(template)
        with self._errors():
            return self._run(sql, params or {})

    def query(self, template: str, params: Mapping[str, Any] | None = None) -> list[dict[str, Any]]:
        sql = self.render(template)
        with self._errors():
            return self._fetch(sql, params or {})

    def insert_rows(self, table: str, rows: Sequence[Mapping[str, Any]]) -> int:
        values = self._row_values(table, rows)
        if values:
            with self._transaction():  # without one, every row would be its own commit
                self._insert(table, _columns_of(table), values)
        return len(values)

    def delete_batch_rows(self, table: str, batch_id: str) -> int:
        _columns_of(table)
        return self.execute(
            f"DELETE FROM {{{table}}} WHERE batch_id = @batch_id", {"batch_id": batch_id}
        )

    def fetch_by_keys(
        self, table: str, key_column: str, keys: Sequence[int], current_only: bool = False
    ) -> list[dict[str, Any]]:
        columns = _columns_of(table)
        if key_column not in columns or (current_only and "is_current" not in columns):
            raise ValueError(f"{table} cannot be filtered that way")
        if not keys:
            return []
        current = " AND is_current" if current_only else ""
        sql = (
            f"SELECT * FROM {table} WHERE {key_column} IN (SELECT UNNEST(?)){current} "
            f"ORDER BY {key_column}"
        )
        with self._errors():
            return self._rows(self._db.execute(sql, [list(keys)]))

    def publish(
        self,
        change_sets: Sequence[ChangeSet],
        statements: Sequence[str],
        checks: Sequence[InvariantCheck],
        params: Mapping[str, Any],
    ) -> None:
        with self._transaction():
            for change_set in change_sets:
                self._apply(change_set)
            for statement in statements:
                self._run(self.render(statement), params)
            failed = [
                check.check_id
                for check in checks
                if self._fetch(self.render(check.sql), params)[0]["violations"] > 0
            ]
            if failed:
                raise InvariantViolationError(failed)

    def replace_table(self, table: str, select_template: str, params: Mapping[str, Any]) -> int:
        columns = ", ".join(_columns_of(table))
        select = self.render(select_template)
        with self._transaction():
            self._db.execute(f"DELETE FROM {table} WHERE TRUE")
            return self._run(f"INSERT INTO {table} ({columns}) {select}", params)

    # Internals. None of these opens a transaction.

    def _run(self, sql: str, params: Mapping[str, Any]) -> int:
        prepared, bound = _prepare(sql, params)
        counted = duckdb.extract_statements(prepared)[-1].type in _COUNTED
        result = self._db.execute(prepared, bound)
        if not counted:
            return 0
        row = result.fetchone()
        return int(row[0]) if row else 0

    def _fetch(self, sql: str, params: Mapping[str, Any]) -> list[dict[str, Any]]:
        prepared, bound = _prepare(sql, params)
        return self._rows(self._db.execute(prepared, bound))

    @staticmethod
    def _rows(result: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
        names = [column[0] for column in result.description or []]
        return [
            {name: _from_db(value) for name, value in zip(names, row, strict=True)}
            for row in result.fetchall()
        ]

    def _row_values(self, table: str, rows: Sequence[Mapping[str, Any]]) -> list[list[Any]]:
        columns = _columns_of(table)
        for row in rows:
            if set(row) != set(columns):
                missing, extra = sorted(set(columns) - set(row)), sorted(set(row) - set(columns))
                raise ValueError(f"wrong columns for {table}: missing {missing}, extra {extra}")
        return [[_to_db(row[column]) for column in columns] for row in rows]

    def _insert(self, into: str, columns: Sequence[str], values: list[list[Any]]) -> None:
        marks = ", ".join("?" * len(columns))
        self._db.executemany(f"INSERT INTO {into} ({', '.join(columns)}) VALUES ({marks})", values)

    def _apply(self, change_set: ChangeSet) -> None:
        table, key = change_set.table, change_set.key_column
        columns = _columns_of(table)
        if key not in columns:
            raise ValueError(f"{table} has no column {key!r}")
        values = self._row_values(table, change_set.rows)
        if change_set.mode == "replace":
            self._db.execute(f"DELETE FROM {table} WHERE TRUE")
        if not values:
            return
        self._db.execute(f"CREATE TEMP TABLE _chg AS SELECT * FROM {table} LIMIT 0")
        self._insert("_chg", columns, values)
        if change_set.mode == "upsert":
            self._db.execute(f"DELETE FROM {table} WHERE {key} IN (SELECT {key} FROM _chg)")
        names = ", ".join(columns)
        self._db.execute(f"INSERT INTO {table} ({names}) SELECT {names} FROM _chg")
        self._db.execute("DROP TABLE _chg")

    @contextmanager
    def _errors(self) -> Iterator[None]:
        try:
            yield
        except duckdb.Error as exc:
            raise WarehouseError(str(exc)) from exc

    @contextmanager
    def _transaction(self) -> Iterator[None]:
        """Commit if the block succeeds; otherwise roll back and raise WarehouseError."""
        try:
            self._db.execute("BEGIN TRANSACTION")
            yield
            self._db.execute("COMMIT")
        except BaseException as exc:
            with suppress(duckdb.Error):  # DuckDB may already have ended the transaction
                self._db.execute("ROLLBACK")
            if isinstance(exc, WarehouseError) or not isinstance(exc, Exception):
                raise
            raise WarehouseError(f"transaction rolled back: {exc}") from exc
