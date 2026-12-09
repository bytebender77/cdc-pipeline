"""The whole pipeline under traffic: Postgres -> Debezium -> Kafka -> Airflow -> warehouse.

Run it on a fresh stack (`make reset && make up`) with the DAGs unpaused: it needs Airflow to do
the loading on its own schedule, so it takes about as long as the traffic plus two or three
Airflow runs. E2E_GENERATE_SECONDS shortens the traffic (default 300).
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path

import pytest
from e2e_support import (
    assert_no_duplicate_versions,
    cdc_ok,
    consumer_lag,
    dag_is_paused,
    ensure_stack,
    generate,
    get_variable,
    in_flight_batches,
    query,
    reconcile,
    set_dag_paused,
    set_variable,
    wait_until,
)

from cdc_pipeline.config import Settings

pytestmark = pytest.mark.e2e

SECONDS = int(os.environ.get("E2E_GENERATE_SECONDS", "300"))
# A bad row stays bad until something fixes it, and each later update of it is quarantined
# too, so the quarantine rate is higher than this. It must stay under the 5 % gate (G8).
BAD_RATE = 0.01


def test_five_minutes_of_traffic_with_bad_data_reconciles(tmp_path: Path) -> None:
    settings = ensure_stack()
    [before] = query("SELECT COUNT(*) AS n FROM quarantine_events")
    if before["n"] != 0:
        pytest.skip("not a fresh stack: quarantine_events is not empty (make reset && make up)")
    manifest = tmp_path / "manifest.jsonl"
    was_paused = dag_is_paused()  # DAGs start paused: this test needs Airflow to do the loading
    allowed = get_variable("cdc_allow_gates")
    set_dag_paused(False)
    # Bad rows stay bad until fixed, so on a table as small as products a few of them push one
    # batch over the 5 % quarantine gate (G8), and the pipeline rightly stops the line. This test
    # *is* the data owner saying the bad rows are on purpose, so it uses the documented override
    # (RUNBOOK, "Overriding a gate"), and puts the variable back afterwards.
    set_variable("cdc_allow_gates", "G8")
    try:
        _run(settings, manifest)
    finally:
        set_variable("cdc_allow_gates", allowed)
        set_dag_paused(was_paused)


def _run(settings: Settings, manifest: Path) -> None:
    summary = generate(SECONDS, bad_rate=BAD_RATE, seed=11, manifest=manifest)
    assert sum(summary["ops"].values()) > 0

    time.sleep(15)  # Debezium may still be emitting the last changes

    def drained() -> bool:
        return consumer_lag(settings) == 0 and in_flight_batches() == 0

    wait_until(drained, 900, 15, "Airflow to load everything that is in Kafka")

    code, results = reconcile()
    assert code == 0, results
    assert [r["entity"] for r in results] == ["customers", "products", "orders"]
    assert all(r["ok"] for r in results)
    assert_no_duplicate_versions()

    bad = [json.loads(line) for line in manifest.read_text().splitlines() if line.strip()]
    assert len(bad) > 0, "the generator wrote no bad rows: raise the rate or the duration"
    written = {(entry["entity"], str(entry["pk"])) for entry in bad}
    quarantined = {
        (row["entity"], row["primary_key_value"])
        for row in query("SELECT DISTINCT entity, primary_key_value FROM quarantine_events")
    }
    # Every bad write was quarantined, and nothing else was. The *number* of quarantined events
    # is higher than the number of bad writes: a bad row that is updated again (with its bad
    # value still in it) is quarantined again, until an update fixes it.
    assert quarantined == written, (sorted(written - quarantined), sorted(quarantined - written))

    report = json.loads(cdc_ok("metrics", "--since-hours", "3", "--format", "json"))
    assert report["batches_by_status"].get("COMMITTED", 0) >= 1
    assert report["events_total"] > 0
