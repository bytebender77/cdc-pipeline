"""The BigQuery adapter against a mocked client: what it sends, not what BigQuery does with it."""

from __future__ import annotations

import os
import re
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from google.cloud import bigquery

from cdc_pipeline.errors import ConfigError, InvariantViolationError, WarehouseError
from cdc_pipeline.quality.audits import invariant_checks
from cdc_pipeline.types import ChangeSet, InvariantCheck
from cdc_pipeline.warehouse import bigquery_adapter
from cdc_pipeline.warehouse.bigquery_adapter import (
    BigQueryWarehouse,
    build_publish_script,
    to_bq_schema,
    to_query_parameter,
)
from cdc_pipeline.warehouse.schema import TABLES
from cdc_pipeline.warehouse.sql_templates import (
    MARK_PUBLISHED,
    RESOLVE_CUSTOMER_SK,
    RESOLVE_PRODUCT_SK,
    render,
)

GOLDEN = Path(__file__).parent / "golden" / "publish_script.sql"
NOW = datetime(2026, 12, 9, 10, 0, 0, 123456, tzinfo=UTC)
BATCH = "b_20261209T101500_3fa9c2"


def qualify(table: str) -> str:
    return f"`proj.ds.{table}`"


@pytest.fixture
def client() -> MagicMock:
    return MagicMock(spec=bigquery.Client)


@pytest.fixture
def wh(client: MagicMock) -> BigQueryWarehouse:
    return BigQueryWarehouse("proj", "ds", "US", client=client)


def job_with(rows: list[dict[str, Any]] | None = None, affected: int | None = None) -> MagicMock:
    job = MagicMock()
    job.result.return_value = rows or []
    job.num_dml_affected_rows = affected
    return job


# Schema and parameters ----------------------------------------------------------------------


def test_schema_types_and_modes_for_every_table() -> None:
    expected = {"int": "INT64", "string": "STRING", "decimal": "NUMERIC", "timestamp": "TIMESTAMP",
                "bool": "BOOL", "date": "DATE"}  # fmt: skip
    for table in TABLES.values():
        fields = to_bq_schema(table)
        assert [f.name for f in fields] == list(table.column_names)
        for field, column in zip(fields, table.columns, strict=True):
            assert field.field_type == expected[column.type], (table.name, column.name)
            assert field.mode == ("NULLABLE" if column.nullable else "REQUIRED")


def test_schema_of_one_table_in_full() -> None:
    fields = to_bq_schema(TABLES["mart_revenue_by_tier_daily"])
    assert [(f.name, f.field_type, f.mode) for f in fields[:3]] == [
        ("order_date", "DATE", "REQUIRED"),
        ("customer_tier", "STRING", "REQUIRED"),
        ("orders_count", "INT64", "REQUIRED"),
    ]


@pytest.mark.parametrize(
    ("value", "kind"),
    [
        (True, "BOOL"),  # not INT64, although bool is an int
        (7, "INT64"),
        ("x", "STRING"),
        (Decimal("1.50"), "NUMERIC"),
        (NOW, "TIMESTAMP"),
        (date(2026, 12, 9), "DATE"),  # not TIMESTAMP, although datetime is a date
    ],
)
def test_query_parameter_types(value: Any, kind: str) -> None:
    parameter = to_query_parameter("p", value)
    assert (parameter.name, parameter.type_, parameter.value) == ("p", kind, value)


def test_a_datetime_parameter_is_sent_as_utc() -> None:
    india = timezone(timedelta(hours=5, minutes=30))
    assert to_query_parameter("at", NOW.astimezone(india)).value == NOW


@pytest.mark.parametrize("bad", [None, 1.5, b"x", [1], datetime(2026, 1, 1)])
def test_query_parameter_rejects_what_it_cannot_type(bad: Any) -> None:
    with pytest.raises(ValueError, match="@p"):
        to_query_parameter("p", bad)


def test_qualify_uses_backticks(wh: BigQueryWarehouse) -> None:
    assert wh.qualify("fact_orders") == "`proj.ds.fact_orders`"
    assert wh.render("SELECT 1 FROM {fact_orders}") == "SELECT 1 FROM `proj.ds.fact_orders`"


# The publish script -------------------------------------------------------------------------


def script_inputs() -> tuple[list[tuple[ChangeSet, str]], list[str], list[InvariantCheck]]:
    def table(name: str) -> str:
        return f"`proj.ds._chg_{name}_{BATCH}`"

    sets = [
        ChangeSet("dim_customer_scd2", "customer_sk", ()),
        ChangeSet("dim_product_scd2", "product_sk", ()),
        ChangeSet("fact_orders", "order_id", ()),
        ChangeSet("mart_revenue_by_tier_daily", "order_date", (), mode="replace"),
    ]
    statements = [
        render(sql, qualify) for sql in (RESOLVE_CUSTOMER_SK, RESOLVE_PRODUCT_SK, MARK_PUBLISHED)
    ]
    checks = [
        InvariantCheck(c.check_id, c.description, render(c.sql, qualify))
        for c in invariant_checks()
    ]
    return [(s, table(s.table)) for s in sets], statements, checks


def test_publish_script_equals_the_golden_file() -> None:
    script = build_publish_script(*script_inputs(), qualify)
    if os.environ.get("UPDATE_GOLDEN"):
        GOLDEN.write_text(script)
    assert script == GOLDEN.read_text()


def test_publish_script_structure() -> None:
    script = build_publish_script(*script_inputs(), qualify)
    lines = script.splitlines()
    assert lines[:2] == ["BEGIN", "  BEGIN TRANSACTION;"]
    assert lines[-5:] == [
        "  COMMIT TRANSACTION;",
        "EXCEPTION WHEN ERROR THEN",
        "  ROLLBACK TRANSACTION;",
        "  RAISE USING MESSAGE = @@error.message;",
        "END;",
    ]
    assert script.count("RAISE USING MESSAGE = 'INVARIANT_FAILED:") == 8
    first_check = script.index("INVARIANT_FAILED:P0_batch_marked")
    assert script.index("UPDATE `proj.ds.fact_orders`") < first_check  # statements before checks
    assert script.index(
        "DELETE FROM `proj.ds.mart_revenue_by_tier_daily` WHERE TRUE;"
    ) < script.index("INSERT INTO `proj.ds.mart_revenue_by_tier_daily`")


# Statements ---------------------------------------------------------------------------------


def test_insert_rows_is_a_load_job_not_streaming(wh: BigQueryWarehouse, client: MagicMock) -> None:
    load_job = MagicMock()
    client.load_table_from_json.return_value = load_job
    row = {name: None for name in TABLES["fact_orders"].column_names}
    row |= {"order_id": 1, "unit_price": Decimal("5.50"), "order_placed_at": NOW,
            "order_updated_at": NOW, "is_deleted": False, "source_lsn": 1, "source_op": "c",
            "batch_id": BATCH, "loaded_at": NOW}  # fmt: skip
    assert wh.insert_rows("fact_orders", [row]) == 1

    [call] = client.load_table_from_json.call_args_list
    records, destination = call.args
    config = call.kwargs["job_config"]
    assert destination == "proj.ds.fact_orders"
    assert config.write_disposition == bigquery.WriteDisposition.WRITE_APPEND
    assert config.source_format == bigquery.SourceFormat.NEWLINE_DELIMITED_JSON
    assert [f.name for f in config.schema] == list(TABLES["fact_orders"].column_names)
    assert records[0]["unit_price"] == "5.50"
    assert records[0]["order_placed_at"] == "2026-12-09T10:00:00.123456Z"
    load_job.result.assert_called_once()  # it waits for the job
    client.insert_rows_json.assert_not_called()
    client.insert_rows.assert_not_called()


def test_insert_nothing_and_bad_input_make_no_job(wh: BigQueryWarehouse, client: MagicMock) -> None:
    assert wh.insert_rows("fact_orders", []) == 0
    with pytest.raises(ValueError, match="wrong columns"):
        wh.insert_rows("fact_orders", [{"order_id": 1}])
    with pytest.raises(ValueError, match="unknown table"):
        wh.insert_rows("nope", [{}])
    client.load_table_from_json.assert_not_called()


def test_execute_and_query(wh: BigQueryWarehouse, client: MagicMock) -> None:
    client.query.return_value = job_with(affected=3)
    sql = "UPDATE {fact_orders} SET status = @status WHERE quantity >= @least AND order_id = 1"
    assert wh.execute(sql, {"status": "paid", "least": 1, "unused": 5}) == 3
    [call] = client.query.call_args_list
    assert "`proj.ds.fact_orders`" in call.args[0]
    sent = {p.name: p.type_ for p in call.kwargs["job_config"].query_parameters}
    assert sent == {"least": "INT64", "status": "STRING"}  # only what the statement uses
    assert call.kwargs["location"] == "US"

    client.query.return_value = job_with(
        rows=[{"at": NOW.astimezone(timezone(timedelta(hours=2)))}]
    )
    [row] = wh.query("SELECT at FROM {fact_orders}")
    assert row["at"] == NOW and row["at"].tzinfo is UTC


def test_a_failed_statement_is_a_warehouse_error(wh: BigQueryWarehouse, client: MagicMock) -> None:
    client.query.side_effect = RuntimeError("400 Syntax error")
    with pytest.raises(WarehouseError, match="Syntax error") as error:
        wh.execute("DELETE FROM {fact_orders} WHERE TRUE")
    assert isinstance(error.value.__cause__, RuntimeError)


def test_fetch_by_keys(wh: BigQueryWarehouse, client: MagicMock) -> None:
    assert wh.fetch_by_keys("dim_customer_scd2", "customer_id", []) == []
    client.query.assert_not_called()
    client.query.return_value = job_with(rows=[{"customer_sk": 2}])
    assert wh.fetch_by_keys("dim_customer_scd2", "customer_id", [10, 11], current_only=True) == [
        {"customer_sk": 2}
    ]
    [call] = client.query.call_args_list
    assert call.args[0].endswith("WHERE customer_id IN UNNEST(@keys) AND is_current")
    [parameter] = call.kwargs["job_config"].query_parameters
    assert (parameter.name, parameter.array_type, parameter.values) == ("keys", "INT64", [10, 11])
    with pytest.raises(ValueError):
        wh.fetch_by_keys("dim_customer_scd2", "nope", [1])


def test_create_tables(wh: BigQueryWarehouse, client: MagicMock) -> None:
    wh.create_tables()
    [dataset_call] = client.create_dataset.call_args_list
    assert dataset_call.args[0].location == "US" and dataset_call.kwargs == {"exists_ok": True}
    created = {c.args[0].table_id: c.args[0] for c in client.create_table.call_args_list}
    assert set(created) == set(TABLES)
    assert all(c.kwargs == {"exists_ok": True} for c in client.create_table.call_args_list)
    orders = created["fact_orders"]
    assert orders.time_partitioning.field == "order_placed_at"
    assert orders.time_partitioning.type_ == "DAY"
    assert orders.clustering_fields == ["customer_id", "product_id"]
    assert created["batch_metadata"].time_partitioning is None
    assert created["batch_metadata"].clustering_fields == ["status"]
    assert created["dim_customer_scd2"].time_partitioning is None


# Publish ------------------------------------------------------------------------------------


def publish_args() -> tuple[list[ChangeSet], list[str], list[InvariantCheck], dict[str, Any]]:
    row = {name: None for name in TABLES["fact_orders"].column_names}
    row |= {"order_id": 1, "order_placed_at": NOW, "order_updated_at": NOW, "is_deleted": False,
            "source_lsn": 1, "source_op": "c", "batch_id": BATCH, "loaded_at": NOW}  # fmt: skip
    sets = [
        ChangeSet("fact_orders", "order_id", (row,)),
        ChangeSet("dim_customer_scd2", "customer_sk", ()),
    ]
    checks = [c for c in invariant_checks() if c.check_id in ("P0_batch_marked", "P1_customer")]
    params = {"batch_id": BATCH, "now": NOW, "events_applied": 1, "events_noop": 0}
    return sets, [MARK_PUBLISHED], checks, params


def test_publish_loads_change_tables_then_runs_one_script(
    wh: BigQueryWarehouse, client: MagicMock
) -> None:
    client.query.return_value = job_with()
    sets, statements, checks, params = publish_args()
    wh.publish(sets, statements, checks, params)

    [load] = client.load_table_from_json.call_args_list
    assert load.args[1] == f"proj.ds._chg_fact_orders_{BATCH}"
    assert load.kwargs["job_config"].write_disposition == bigquery.WriteDisposition.WRITE_TRUNCATE
    client.create_table.assert_called_once()  # the empty change set becomes an empty table
    assert client.create_table.call_args.args[0].table_id == f"_chg_dim_customer_scd2_{BATCH}"
    assert client.update_table.call_count == 2  # both expire in a day
    assert client.update_table.call_args.args[1] == ["expires"]

    [script_call] = client.query.call_args_list  # ONE script job for the whole publish
    script = script_call.args[0]
    assert script.startswith("BEGIN\n  BEGIN TRANSACTION;")
    assert f"`proj.ds._chg_fact_orders_{BATCH}`" in script
    assert {p.name for p in script_call.kwargs["job_config"].query_parameters} == {
        "batch_id", "now", "events_applied", "events_noop",
    }  # fmt: skip
    dropped = {c.args[0] for c in client.delete_table.call_args_list}
    assert {
        f"proj.ds._chg_fact_orders_{BATCH}",
        f"proj.ds._chg_dim_customer_scd2_{BATCH}",
    } <= dropped


def test_a_failed_invariant_becomes_invariant_violation_error(
    wh: BigQueryWarehouse, client: MagicMock
) -> None:
    failing = MagicMock()
    failing.result.side_effect = RuntimeError("400 INVARIANT_FAILED:P1_customer at [20:5]; job abc")
    client.query.return_value = failing
    with pytest.raises(InvariantViolationError) as error:
        wh.publish(*publish_args())
    assert error.value.check_ids == ("P1_customer",)
    assert client.delete_table.called  # the change tables are dropped even so


def test_any_other_failure_is_a_warehouse_error(wh: BigQueryWarehouse, client: MagicMock) -> None:
    failing = MagicMock()
    failing.result.side_effect = RuntimeError("503 backend error")
    client.query.return_value = failing
    with pytest.raises(WarehouseError, match="503 backend error") as error:
        wh.publish(*publish_args())
    assert not isinstance(error.value, InvariantViolationError)
    assert isinstance(error.value.__cause__, RuntimeError)


def test_a_failed_load_stops_before_any_script(wh: BigQueryWarehouse, client: MagicMock) -> None:
    client.load_table_from_json.return_value.result.side_effect = RuntimeError("quota exceeded")
    with pytest.raises(WarehouseError, match="quota exceeded"):
        wh.publish(*publish_args())
    client.query.assert_not_called()


def test_publish_needs_a_safe_batch_id(wh: BigQueryWarehouse, client: MagicMock) -> None:
    sets, statements, checks, params = publish_args()
    with pytest.raises(ValueError, match="batch_id"):
        wh.publish(sets, statements, checks, {**params, "batch_id": "b-1; DROP TABLE x"})
    client.load_table_from_json.assert_not_called()


def test_publish_without_a_batch_id_uses_a_random_suffix(
    wh: BigQueryWarehouse, client: MagicMock
) -> None:
    client.query.return_value = job_with()
    sets, _, _, _ = publish_args()
    wh.publish(sets[:1], [], [], {})
    [load] = client.load_table_from_json.call_args_list
    assert re.fullmatch(r"proj\.ds\._chg_fact_orders_[0-9a-f]{12}", load.args[1])


def test_a_bad_row_is_a_warehouse_error_before_any_script(
    wh: BigQueryWarehouse, client: MagicMock
) -> None:
    broken = ChangeSet("fact_orders", "order_id", ({"order_id": 1},))
    with pytest.raises(WarehouseError, match="before the transaction") as error:
        wh.publish([broken], [], [], {"batch_id": BATCH})
    assert error.value.__cause__ is not None
    client.query.assert_not_called()


def test_the_failed_check_is_reported_once(wh: BigQueryWarehouse, client: MagicMock) -> None:
    failing = MagicMock()
    failing.result.side_effect = RuntimeError(
        "INVARIANT_FAILED:X ... job details: INVARIANT_FAILED:X, INVARIANT_FAILED:Y"
    )
    client.query.return_value = failing
    with pytest.raises(InvariantViolationError) as error:
        wh.publish(*publish_args())
    assert error.value.check_ids == ("X", "Y")


def test_replace_table_is_one_transaction_script(wh: BigQueryWarehouse, client: MagicMock) -> None:
    client.query.side_effect = [job_with(), job_with(rows=[{"n": 4}])]
    select = (
        "SELECT CAST(@built_at AS DATE), 'gold', 1, 1, 1, 0, @built_at, @batch_id "
        "FROM {fact_orders}"
    )
    assert (
        wh.replace_table("mart_revenue_by_tier_daily", select, {"built_at": NOW, "batch_id": BATCH})
        == 4
    )
    script = client.query.call_args_list[0].args[0]
    assert "BEGIN TRANSACTION;" in script and "COMMIT TRANSACTION;" in script
    assert "DELETE FROM `proj.ds.mart_revenue_by_tier_daily` WHERE TRUE;" in script
    assert "INSERT INTO `proj.ds.mart_revenue_by_tier_daily` (order_date" in script
    assert script.index("DELETE") < script.index("INSERT") < script.index("COMMIT")


def test_delete_batch_rows(wh: BigQueryWarehouse, client: MagicMock) -> None:
    client.query.return_value = job_with(affected=2)
    assert wh.delete_batch_rows("raw_cdc_events", BATCH) == 2
    assert (
        client.query.call_args.args[0]
        == "DELETE FROM `proj.ds.raw_cdc_events` WHERE batch_id = @batch_id"
    )
    with pytest.raises(ValueError, match="unknown table"):
        wh.delete_batch_rows("nope", BATCH)


def test_close_closes_the_client(wh: BigQueryWarehouse, client: MagicMock) -> None:
    with wh:
        pass
    client.close.assert_called_once()


# Factory ------------------------------------------------------------------------------------


def test_the_factory_builds_a_bigquery_warehouse(monkeypatch: pytest.MonkeyPatch) -> None:
    from cdc_pipeline.config import load_settings
    from cdc_pipeline.warehouse.factory import make_warehouse

    made: dict[str, Any] = {}

    def fake_client(project: str, location: str) -> MagicMock:
        made.update(project=project, location=location)
        return MagicMock()

    monkeypatch.setattr(bigquery_adapter.bigquery, "Client", fake_client)
    env = {"SOURCE_DB_PASSWORD": "x", "DEBEZIUM_DB_PASSWORD": "y", "WAREHOUSE_BACKEND": "bigquery"}
    with pytest.raises(ConfigError, match="BQ_PROJECT"):
        load_settings(env)
    settings = load_settings(
        {**env, "BQ_PROJECT": "my-proj", "BQ_DATASET": "dsx", "BQ_LOCATION": "EU"}
    )
    warehouse = make_warehouse(settings)
    assert isinstance(warehouse, BigQueryWarehouse)
    assert warehouse.qualify("fact_orders") == "`my-proj.dsx.fact_orders`"
    assert made == {"project": "my-proj", "location": "EU"}
