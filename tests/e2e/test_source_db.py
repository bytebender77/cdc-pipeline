"""The real source database (`make up`, then `make test-e2e`).

Each test runs inside one transaction that is rolled back, so it leaves no rows and Debezium
never sees an event. `conn.transaction()` blocks become savepoints inside it.
"""

from __future__ import annotations

import itertools
import json
import random
from collections.abc import Iterator
from datetime import timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest

from cdc_pipeline.config import load_settings
from cdc_pipeline.generator import traffic
from cdc_pipeline.generator.seed import seed_database
from cdc_pipeline.generator.traffic import OPERATION_WEIGHTS, TrafficConfig, run_traffic
from cdc_pipeline.timeutil import utc_now

pytestmark = pytest.mark.e2e

TABLES = ["customers", "orders", "products"]


@pytest.fixture
def conn() -> Iterator[psycopg.Connection[Any]]:
    with psycopg.connect(load_settings().source_dsn(), connect_timeout=5) as connection:
        connection.execute("SELECT 1")  # open the outer transaction
        try:
            yield connection
        finally:
            connection.rollback()


def query(conn: psycopg.Connection[Any], sql: str, *params: Any) -> list[tuple[Any, ...]]:
    return conn.execute(sql, params or None).fetchall()


def value(conn: psycopg.Connection[Any], sql: str, *params: Any) -> Any:
    return query(conn, sql, *params)[0][0]


def counts(conn: psycopg.Connection[Any]) -> dict[str, int]:
    return {table: value(conn, f"SELECT count(*) FROM {table}") for table in TABLES}


def run(conn: psycopg.Connection[Any], tmp_path: Path, **options: Any) -> Any:
    now = utc_now()

    def sleep(seconds: float) -> None:
        nonlocal now
        now += timedelta(seconds=seconds)

    config = TrafficConfig(manifest_path=tmp_path / "manifest.jsonl", seed=5, **options)
    return run_traffic(conn, config, now_fn=lambda: now, sleep_fn=sleep)


def test_tables_and_columns(conn: psycopg.Connection[Any]) -> None:
    rows = query(
        conn,
        "SELECT table_name, column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = 'public' ORDER BY table_name, ordinal_position",
    )
    columns: dict[str, list[tuple[str, str]]] = {}
    for table, column, data_type in rows:
        if column != "loyalty_points":  # added for good by `generate --scenario schema_drift`
            columns.setdefault(table, []).append((column, data_type))
    timestamp = ("updated_at", "timestamp with time zone")
    assert columns == {
        "customers": [
            ("customer_id", "bigint"),
            ("name", "text"),
            ("email", "text"),
            ("city", "text"),
            ("tier", "text"),
            timestamp,
        ],
        "orders": [
            ("order_id", "bigint"),
            ("customer_id", "bigint"),
            ("product_id", "bigint"),
            ("quantity", "integer"),
            ("status", "text"),
            timestamp,
        ],
        "products": [
            ("product_id", "bigint"),
            ("name", "text"),
            ("category", "text"),
            ("price", "numeric"),
            timestamp,
        ],
    }
    constraints = "SELECT count(*) FROM pg_constraint WHERE contype IN ('f', 'c') AND conrelid > 0"
    assert value(conn, constraints + " AND connamespace = 'public'::regnamespace") == 0


def test_replication_setup(conn: psycopg.Connection[Any]) -> None:
    assert value(conn, "SHOW wal_level") == "logical"
    identity = query(
        conn,
        "SELECT relname, relreplident, pg_get_userbyid(relowner) FROM pg_class "
        "WHERE relname = ANY(%s) AND relkind = 'r' ORDER BY relname",
        TABLES,
    )
    assert identity == [(table, "f", "app") for table in TABLES]
    published = query(
        conn,
        "SELECT tablename FROM pg_publication_tables WHERE pubname = 'cdc_publication' "
        "ORDER BY tablename",
    )
    assert [row[0] for row in published] == TABLES


def test_debezium_role_can_replicate_and_only_read(conn: psycopg.Connection[Any]) -> None:
    assert query(
        conn, "SELECT rolreplication, rolsuper, rolcanlogin FROM pg_roles WHERE rolname='debezium'"
    ) == [(True, False, True)]
    for table in TABLES:
        privileges = {
            privilege: value(
                conn, "SELECT has_table_privilege('debezium', %s, %s)", table, privilege
            )
            for privilege in ("SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE")
        }
        assert privileges == {
            "SELECT": True,
            "INSERT": False,
            "UPDATE": False,
            "DELETE": False,
            "TRUNCATE": False,
        }, table


def test_debezium_role_can_log_in(conn: psycopg.Connection[Any]) -> None:
    settings = load_settings()
    assert settings.debezium_db_password is not None
    with psycopg.connect(
        host=settings.source_db_host,
        port=settings.source_db_port,
        dbname=settings.source_db_name,
        user=settings.debezium_db_user,
        password=settings.debezium_db_password,
        connect_timeout=5,
    ) as debezium:
        debezium.execute("SELECT * FROM customers LIMIT 1")


def test_app_role_can_monitor(conn: psycopg.Connection[Any]) -> None:
    assert value(conn, "SELECT current_user") == "app"
    assert value(conn, "SELECT pg_has_role('app', 'pg_monitor', 'member')") is True
    assert (
        value(conn, "SELECT rolsuper OR rolreplication FROM pg_roles WHERE rolname='app'") is False
    )
    query(conn, "SELECT * FROM pg_replication_slots")


def test_trigger_bumps_updated_at_unless_set_explicitly(conn: psycopg.Connection[Any]) -> None:
    pk = value(
        conn,
        "INSERT INTO customers (name, updated_at) VALUES ('t', '2000-01-01Z') "
        "RETURNING customer_id",
    )
    bumped = (
        "UPDATE customers SET city = 'Pune' WHERE customer_id = %s RETURNING updated_at = now()"
    )
    assert value(conn, bumped, pk) is True
    kept = (
        "UPDATE customers SET updated_at = '2100-01-01Z' WHERE customer_id = %s "
        "RETURNING updated_at = '2100-01-01Z'"
    )
    assert value(conn, kept, pk) is True


def test_seed_database_counts_match(conn: psycopg.Connection[Any]) -> None:
    before = counts(conn)
    inserted = seed_database(conn, 5, 3, 7, random.Random(42))
    assert inserted == {"customers": 5, "products": 3, "orders": 7}
    assert counts(conn) == {table: before[table] + inserted[table] for table in TABLES}


@pytest.mark.parametrize("bad_data_rate", [0.0, 1.0])
def test_every_operation_runs_against_the_real_tables(
    conn: psycopg.Connection[Any],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    bad_data_rate: float,
) -> None:
    seed_database(conn, 10, 5, 20, random.Random(1))
    kinds = itertools.cycle(OPERATION_WEIGHTS)
    monkeypatch.setattr(traffic, "choose_operation", lambda rng: next(kinds))
    summary = run(
        conn, tmp_path, rate_per_second=40.0, duration_seconds=4, bad_data_rate=bad_data_rate
    )
    assert sum(summary.ops.values()) == 160
    assert set(summary.ops) == set(OPERATION_WEIGHTS)
    assert bool(summary.bad) is (bad_data_rate > 0)


def test_scenarios_run_against_the_real_tables(
    conn: psycopg.Connection[Any], tmp_path: Path
) -> None:
    seed_database(conn, 30, 5, 50, random.Random(1))

    orders = counts(conn)["orders"]
    summary = run(conn, tmp_path, duration_seconds=0, scenario="mass_delete")
    assert summary.ops["mass_delete_order"] == round(orders * 0.6)
    assert counts(conn)["orders"] == orders - round(orders * 0.6)

    run(conn, tmp_path, duration_seconds=0, scenario="schema_drift")
    assert value(conn, "SELECT count(loyalty_points) FROM customers") >= 20

    run(conn, tmp_path, duration_seconds=0, scenario="orphans")
    lines = [json.loads(line) for line in (tmp_path / "manifest.jsonl").read_text().splitlines()]
    orphan_ids = [line["pk"] for line in lines if line["kind"] == "orphan_order"]
    missing = (
        "SELECT count(*) FROM orders o WHERE o.order_id = ANY(%s) AND NOT EXISTS "
        "(SELECT 1 FROM customers c WHERE c.customer_id = o.customer_id)"
    )
    assert value(conn, missing, orphan_ids) == 20
