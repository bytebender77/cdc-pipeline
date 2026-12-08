"""The warehouse adapter interface (docs/INTERFACES.md §4.17).

Business logic talks only to this class. Statements are templates (see `sql_templates`), and
every datetime going in or out is timezone-aware UTC. Parameters must never be None; allowed
types are int, str, bool, Decimal, datetime and date.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from typing import Any, ClassVar, Literal, Self

from cdc_pipeline.types import ChangeSet, InvariantCheck
from cdc_pipeline.warehouse import sql_templates


class WarehouseAdapter(ABC):
    backend: ClassVar[Literal["duckdb", "bigquery"]]

    @abstractmethod
    def create_tables(self) -> None:
        """Create every table in TABLES that does not exist. Safe to repeat."""

    @abstractmethod
    def qualify(self, table: str) -> str:
        """The name of a table as this backend writes it in SQL."""

    def render(self, template: str) -> str:
        return sql_templates.render(template, self.qualify)

    @abstractmethod
    def execute(self, template: str, params: Mapping[str, Any] | None = None) -> int:
        """Run one statement; return the affected row count, or 0 if unknown."""

    @abstractmethod
    def query(self, template: str, params: Mapping[str, Any] | None = None) -> list[dict[str, Any]]:
        """Rows as dicts holding int, str, Decimal, bool, aware datetime, date or None."""

    @abstractmethod
    def insert_rows(self, table: str, rows: Sequence[Mapping[str, Any]]) -> int:
        """Append rows that have exactly the table's columns; return how many."""

    @abstractmethod
    def delete_batch_rows(self, table: str, batch_id: str) -> int: ...

    def replace_batch_rows(
        self, table: str, batch_id: str, rows: Sequence[Mapping[str, Any]]
    ) -> int:
        """Delete then insert, so that repeating a pipeline step does not duplicate rows."""
        self.delete_batch_rows(table, batch_id)
        return self.insert_rows(table, rows)

    @abstractmethod
    def fetch_by_keys(
        self, table: str, key_column: str, keys: Sequence[int], current_only: bool = False
    ) -> list[dict[str, Any]]:
        """Rows whose `key_column` is in `keys` (and `is_current`, if asked)."""

    @abstractmethod
    def publish(
        self,
        change_sets: Sequence[ChangeSet],
        statements: Sequence[str],
        checks: Sequence[InvariantCheck],
        params: Mapping[str, Any],
    ) -> None:
        """Apply everything in ONE transaction, in this order:

        1. each ChangeSet: `upsert` deletes the rows' keys, `replace` deletes all; then insert
        2. each statement template, with `params`
        3. each check; any `violations > 0` rolls back and raises InvariantViolationError
        4. commit

        Any other failure rolls back and raises WarehouseError with the cause chained.
        """

    @abstractmethod
    def replace_table(self, table: str, select_template: str, params: Mapping[str, Any]) -> int:
        """Atomically swap a table's content for the result of a SELECT; return the row count."""

    @abstractmethod
    def close(self) -> None: ...

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
