from __future__ import annotations

from datetime import UTC, datetime, timedelta

from builders import make_batch, make_raw_event, make_stg_row

from cdc_pipeline.housekeeping import purge_staging
from cdc_pipeline.pipeline.batch_store import BatchStore
from cdc_pipeline.types import BatchStatus
from cdc_pipeline.warehouse.duckdb_adapter import DuckDBWarehouse

NOW = datetime(2026, 12, 9, 12, 0, 0, tzinfo=UTC)
S = BatchStatus
OLD = NOW - timedelta(days=8)
RECENT = NOW - timedelta(days=2)


def count(wh: DuckDBWarehouse, table: str, batch_id: str) -> int:
    rows = wh.query(f"SELECT COUNT(*) AS n FROM {{{table}}} WHERE batch_id = @b", {"b": batch_id})
    return int(rows[0]["n"])


def stage(wh: DuckDBWarehouse, batch_id: str, status: BatchStatus, when: datetime) -> None:
    BatchStore(wh).create(make_batch(batch_id, status, when))
    for entity, key in (("customers", 1), ("products", 2), ("orders", 3)):
        row = make_stg_row(entity, "c", key, 100, when, batch_id=batch_id)
        wh.insert_rows(f"stg_{entity}", [{**row, "staged_at": when}])
    wh.insert_rows(
        "raw_cdc_events", [make_raw_event("cdc.public.orders", 0, 0, "{}", batch_id).to_row()]
    )


def test_old_staging_of_finished_batches_is_deleted(duckdb_wh: DuckDBWarehouse) -> None:
    wh = duckdb_wh
    for number, status in enumerate([S.COMMITTED, S.BLOCKED, S.ABANDONED]):
        stage(wh, f"b_2026120{number}T000000_aaaaaa", status, OLD)
    deleted = purge_staging(wh, NOW, 7)
    assert deleted == {"stg_customers": 3, "stg_products": 3, "stg_orders": 3}
    for number in range(3):
        for table in ("stg_customers", "stg_products", "stg_orders"):
            assert count(wh, table, f"b_2026120{number}T000000_aaaaaa") == 0


def test_recent_and_unfinished_batches_are_kept(duckdb_wh: DuckDBWarehouse) -> None:
    wh = duckdb_wh
    stage(wh, "b_20261201T000000_aaaaaa", S.COMMITTED, RECENT)  # inside the retention
    for number, status in enumerate([S.STARTED, S.EXTRACTED, S.STAGED, S.AUDITED, S.PUBLISHED]):
        stage(wh, f"b_2026112{number}T000000_bbbbbb", status, OLD)  # old, but not finished
    assert purge_staging(wh, NOW, 7) == {"stg_customers": 0, "stg_products": 0, "stg_orders": 0}
    assert count(wh, "stg_orders", "b_20261201T000000_aaaaaa") == 1
    assert sum(count(wh, "stg_orders", f"b_2026112{n}T000000_bbbbbb") for n in range(5)) == 5


def test_the_retention_boundary(duckdb_wh: DuckDBWarehouse) -> None:
    wh = duckdb_wh
    stage(wh, "b_20261201T000000_aaaaaa", S.COMMITTED, NOW - timedelta(days=7))  # exactly 7 days
    stage(wh, "b_20261202T000000_bbbbbb", S.COMMITTED, NOW - timedelta(days=7, seconds=1))
    purge_staging(wh, NOW, 7)
    assert count(wh, "stg_orders", "b_20261201T000000_aaaaaa") == 1
    assert count(wh, "stg_orders", "b_20261202T000000_bbbbbb") == 0


def test_raw_and_quarantine_are_never_touched(duckdb_wh: DuckDBWarehouse) -> None:
    wh = duckdb_wh
    stage(wh, "b_20261201T000000_aaaaaa", S.COMMITTED, OLD)
    wh.insert_rows("quarantine_events", [{
        "batch_id": "b_20261201T000000_aaaaaa", "kafka_topic": "cdc.public.orders",
        "kafka_partition": 0, "kafka_offset": 9, "entity": "orders", "source_op": "c",
        "primary_key_value": "3", "source_lsn": 1, "contract_version": 1,
        "violation_rules": "NOT_NULL", "violations": "[]", "message_value": "{}",
        "quarantined_at": OLD,
    }])  # fmt: skip
    purge_staging(wh, NOW, 7)
    assert count(wh, "raw_cdc_events", "b_20261201T000000_aaaaaa") == 1
    assert count(wh, "quarantine_events", "b_20261201T000000_aaaaaa") == 1
    assert count(wh, "batch_metadata", "b_20261201T000000_aaaaaa") == 1


def test_a_second_purge_deletes_nothing(duckdb_wh: DuckDBWarehouse) -> None:
    stage(duckdb_wh, "b_20261201T000000_aaaaaa", S.COMMITTED, OLD)
    purge_staging(duckdb_wh, NOW, 7)
    assert purge_staging(duckdb_wh, NOW, 7) == {
        "stg_customers": 0,
        "stg_products": 0,
        "stg_orders": 0,
    }
