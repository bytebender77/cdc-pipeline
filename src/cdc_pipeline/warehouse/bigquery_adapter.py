"""BigQuery warehouse (docs/DESIGN.md §13.3, docs/INTERFACES.md §6.2).

Rows go in by batch load jobs, never streaming inserts, so they are visible to DML at once.
`publish` loads each change set into a short-lived table, then runs ONE multi-statement
transaction script: it either applies everything or nothing.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

from google.cloud import bigquery

from cdc_pipeline.errors import InvariantViolationError, WarehouseError
from cdc_pipeline.timeutil import isoformat_z
from cdc_pipeline.types import ChangeSet, InvariantCheck
from cdc_pipeline.warehouse.base import WarehouseAdapter
from cdc_pipeline.warehouse.schema import TABLES, LogicalType, TableSchema
from cdc_pipeline.warehouse.sql_templates import param_names

_BQ_TYPES: dict[LogicalType, str] = {
    "int": "INT64",
    "string": "STRING",
    "decimal": "NUMERIC",
    "timestamp": "TIMESTAMP",
    "bool": "BOOL",
    "date": "DATE",
}
_TIMEOUT_S = 600
_CHANGE_TABLE_LIFETIME = timedelta(days=1)
_FAILED_CHECK = re.compile(r"INVARIANT_FAILED:(\w+)")
_SAFE_ID = re.compile(r"^\w+$")


def to_bq_schema(table: TableSchema) -> list[bigquery.SchemaField]:
    return [
        bigquery.SchemaField(
            column.name, _BQ_TYPES[column.type], mode="NULLABLE" if column.nullable else "REQUIRED"
        )
        for column in table.columns
    ]


def to_query_parameter(name: str, value: Any) -> bigquery.ScalarQueryParameter:
    """A typed parameter. bool and datetime come first: they subclass int and date."""
    if value is None:
        raise ValueError(f"parameter @{name} is None; use a different template")
    if isinstance(value, bool):
        return bigquery.ScalarQueryParameter(name, "BOOL", value)
    if isinstance(value, int):
        return bigquery.ScalarQueryParameter(name, "INT64", value)
    if isinstance(value, str):
        return bigquery.ScalarQueryParameter(name, "STRING", value)
    if isinstance(value, Decimal):
        return bigquery.ScalarQueryParameter(name, "NUMERIC", value)
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise ValueError(f"parameter @{name} is a naive datetime")
        return bigquery.ScalarQueryParameter(name, "TIMESTAMP", value.astimezone(UTC))
    if isinstance(value, date):
        return bigquery.ScalarQueryParameter(name, "DATE", value)
    raise ValueError(f"parameter @{name} has unsupported value {value!r}")


def _statements(parts: Sequence[str], indent: str = "  ") -> str:
    return "\n".join(f"{indent}{part.strip()};" for part in parts)


def build_publish_script(
    change_tables: Sequence[tuple[ChangeSet, str]],
    statements: Sequence[str],
    checks: Sequence[InvariantCheck],
    qualify: Callable[[str], str],
) -> str:
    """The transaction: apply each change table, run the statements, then one IF per check.

    `change_tables` pairs each change set with its already qualified change table. A failed check
    raises `INVARIANT_FAILED:<id>`; any error rolls back and is raised again with its message.
    """
    lines = ["BEGIN", "  BEGIN TRANSACTION;"]
    for change_set, change_table in change_tables:
        target = qualify(change_set.table)
        columns = ", ".join(TABLES[change_set.table].column_names)
        key = change_set.key_column
        if change_set.mode == "replace":
            lines.append(f"  DELETE FROM {target} WHERE TRUE;")
        else:
            lines.append(
                f"  DELETE FROM {target} WHERE {key} IN (SELECT {key} FROM {change_table});"
            )
        lines.append(f"  INSERT INTO {target} ({columns}) SELECT {columns} FROM {change_table};")
    lines.append(_statements(statements))
    for check in checks:
        sql = check.sql.strip()
        lines.append(f"  IF (SELECT violations FROM ({sql})) > 0 THEN")
        lines.append(f"    RAISE USING MESSAGE = 'INVARIANT_FAILED:{check.check_id}';")
        lines.append("  END IF;")
    lines += [
        "  COMMIT TRANSACTION;",
        "EXCEPTION WHEN ERROR THEN",
        "  ROLLBACK TRANSACTION;",
        "  RAISE USING MESSAGE = @@error.message;",
        "END;",
    ]
    return "\n".join(line for line in lines if line.strip()) + "\n"


def _json_value(value: Any) -> Any:
    if isinstance(value, datetime):
        return isoformat_z(value)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    return value


def _from_bq(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.astimezone(UTC)
    return value


class BigQueryWarehouse(WarehouseAdapter):
    backend = "bigquery"

    def __init__(
        self,
        project: str,
        dataset: str,
        location: str,
        client: bigquery.Client | None = None,
    ) -> None:
        self._project, self._dataset, self._location = project, dataset, location
        self._client = client or bigquery.Client(project=project, location=location)

    # Interface ------------------------------------------------------------------------------

    def create_tables(self) -> None:
        with self._errors():
            dataset = bigquery.Dataset(f"{self._project}.{self._dataset}")
            dataset.location = self._location
            self._client.create_dataset(dataset, exists_ok=True)
            for table in TABLES.values():
                definition = bigquery.Table(self._table_id(table.name), schema=to_bq_schema(table))
                if table.partition_by:
                    definition.time_partitioning = bigquery.TimePartitioning(
                        type_=bigquery.TimePartitioningType.DAY, field=table.partition_by
                    )
                if table.cluster_by:
                    definition.clustering_fields = list(table.cluster_by)
                self._client.create_table(definition, exists_ok=True)

    def qualify(self, table: str) -> str:
        return f"`{self._table_id(table)}`"

    def execute(self, template: str, params: Mapping[str, Any] | None = None) -> int:
        job = self._run(self.render(template), params or {})
        return int(job.num_dml_affected_rows or 0)

    def query(self, template: str, params: Mapping[str, Any] | None = None) -> list[dict[str, Any]]:
        job = self._run(self.render(template), params or {})
        with self._errors():
            return [
                {k: _from_bq(v) for k, v in row.items()} for row in job.result(timeout=_TIMEOUT_S)
            ]

    def insert_rows(self, table: str, rows: Sequence[Mapping[str, Any]]) -> int:
        schema = self._schema(table)
        columns = schema.column_names
        for row in rows:
            if set(row) != set(columns):
                missing, extra = sorted(set(columns) - set(row)), sorted(set(row) - set(columns))
                raise ValueError(f"wrong columns for {table}: missing {missing}, extra {extra}")
        if not rows:
            return 0
        self._load(self._table_id(table), schema, rows, bigquery.WriteDisposition.WRITE_APPEND)
        return len(rows)

    def delete_batch_rows(self, table: str, batch_id: str) -> int:
        self._schema(table)
        return self.execute(
            f"DELETE FROM {{{table}}} WHERE batch_id = @batch_id", {"batch_id": batch_id}
        )

    def fetch_by_keys(
        self, table: str, key_column: str, keys: Sequence[int], current_only: bool = False
    ) -> list[dict[str, Any]]:
        if key_column not in self._schema(table).column_names:
            raise ValueError(f"{table} has no column {key_column!r}")
        if not keys:
            return []
        sql = self.render(f"SELECT * FROM {{{table}}} WHERE {key_column} IN UNNEST(@keys)")
        if current_only:
            sql += " AND is_current"
        config = bigquery.QueryJobConfig(
            query_parameters=[bigquery.ArrayQueryParameter("keys", "INT64", list(keys))]
        )
        with self._errors():
            job = self._client.query(sql, job_config=config, location=self._location)
            return [
                {k: _from_bq(v) for k, v in row.items()} for row in job.result(timeout=_TIMEOUT_S)
            ]

    def publish(
        self,
        change_sets: Sequence[ChangeSet],
        statements: Sequence[str],
        checks: Sequence[InvariantCheck],
        params: Mapping[str, Any],
    ) -> None:
        # Change tables are named after the batch; without one (tests) a random suffix does.
        batch_id = str(params["batch_id"]) if "batch_id" in params else uuid.uuid4().hex[:12]
        if not _SAFE_ID.match(batch_id):
            raise ValueError(f"batch_id may only hold letters, digits and _: {batch_id!r}")
        loaded: list[str] = []
        try:
            try:
                tables = []
                for change_set in change_sets:
                    table_id = self._load_change_table(change_set, batch_id)
                    loaded.append(table_id)
                    tables.append((change_set, f"`{table_id}`"))
                script = build_publish_script(
                    tables,
                    [self.render(s) for s in statements],
                    [InvariantCheck(c.check_id, c.description, self.render(c.sql)) for c in checks],
                    self.qualify,
                )
            except Exception as exc:
                if isinstance(exc, WarehouseError):
                    raise
                raise WarehouseError(f"publish failed before the transaction: {exc}") from exc
            try:
                self._submit(script, params)
            except Exception as exc:
                # The message can repeat the id (in the error and in the job details).
                failed = list(dict.fromkeys(_FAILED_CHECK.findall(str(exc))))
                if failed:
                    raise InvariantViolationError(failed) from exc
                raise WarehouseError(f"publish rolled back: {exc}") from exc
        finally:
            for table_id in loaded:  # a table that is not dropped here expires within a day
                with suppress(Exception):
                    self._client.delete_table(table_id, not_found_ok=True)

    def replace_table(self, table: str, select_template: str, params: Mapping[str, Any]) -> int:
        self._schema(table)
        target = self.qualify(table)
        columns = ", ".join(TABLES[table].column_names)
        script = "\n".join(
            [
                "BEGIN",
                "  BEGIN TRANSACTION;",
                f"  DELETE FROM {target} WHERE TRUE;",
                f"  INSERT INTO {target} ({columns}) {self.render(select_template).strip()};",
                "  COMMIT TRANSACTION;",
                "EXCEPTION WHEN ERROR THEN",
                "  ROLLBACK TRANSACTION;",
                "  RAISE USING MESSAGE = @@error.message;",
                "END;",
            ]
        )
        self._run(script, params)
        [row] = self.query(f"SELECT COUNT(*) AS n FROM {{{table}}}")
        return int(row["n"])

    def close(self) -> None:
        self._client.close()  # type: ignore[no-untyped-call]

    # Internals ------------------------------------------------------------------------------

    def _table_id(self, table: str) -> str:
        return f"{self._project}.{self._dataset}.{table}"

    @staticmethod
    def _schema(table: str) -> TableSchema:
        if table not in TABLES:
            raise ValueError(f"unknown table: {table!r}")
        return TABLES[table]

    @contextmanager
    def _errors(self) -> Iterator[None]:
        """Turn a client error into WarehouseError; our own ValueError and WarehouseError pass."""
        try:
            yield
        except (ValueError, WarehouseError):
            raise
        except Exception as exc:
            raise WarehouseError(str(exc)) from exc

    def _submit(self, sql: str, params: Mapping[str, Any]) -> Any:
        """Run one statement or script and wait for it. Only the parameters it uses are sent."""
        used = sorted(param_names(sql) & set(params))
        config = bigquery.QueryJobConfig(
            query_parameters=[to_query_parameter(name, params[name]) for name in used]
        )
        job = self._client.query(sql, job_config=config, location=self._location)
        job.result(timeout=_TIMEOUT_S)
        return job

    def _run(self, sql: str, params: Mapping[str, Any]) -> Any:
        with self._errors():
            return self._submit(sql, params)

    def _load(
        self, destination: str, schema: TableSchema, rows: Sequence[Mapping[str, Any]], mode: str
    ) -> None:
        """A load job, waited for: no streaming buffer, so DML sees the rows at once."""
        records = [{c: _json_value(row[c]) for c in schema.column_names} for row in rows]
        config = bigquery.LoadJobConfig(
            schema=to_bq_schema(schema),
            write_disposition=mode,
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        )
        with self._errors():
            job = self._client.load_table_from_json(
                records, destination, job_config=config, location=self._location
            )
            job.result(timeout=_TIMEOUT_S)

    def _load_change_table(self, change_set: ChangeSet, batch_id: str) -> str:
        """The change set as its own table, `_chg_<table>_<batch_id>`, expiring in a day."""
        schema = self._schema(change_set.table)
        table_id = self._table_id(f"_chg_{change_set.table}_{batch_id}")
        if change_set.rows:
            self._load(table_id, schema, change_set.rows, bigquery.WriteDisposition.WRITE_TRUNCATE)
        else:  # a load job needs rows; drop any leftover of an earlier try, then make it empty
            self._client.delete_table(table_id, not_found_ok=True)
            self._client.create_table(bigquery.Table(table_id, schema=to_bq_schema(schema)))
        created = self._client.get_table(table_id)
        created.expires = datetime.now(UTC) + _CHANGE_TABLE_LIFETIME
        self._client.update_table(created, ["expires"])
        return table_id
