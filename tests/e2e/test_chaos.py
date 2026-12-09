"""Four ways to break the pipeline, each ending in a clean `cdc reconcile` (DESIGN §14.3).

Airflow's scheduler is paused while these run, so the batches here are the only ones: they are
started by hand with the host `cdc`, and the failure is injected between two steps. Each test ends
with `settle()`: load what is in Kafka, reconcile, repeat until clean; and no duplicate versions.

E2E_CONNECT_DOWN_SECONDS shortens the Connect outage of scenario (b) (default 300).
"""

from __future__ import annotations

import json
import os
import subprocess
import time
from collections.abc import Iterator
from datetime import datetime

import pytest
from e2e_support import (
    assert_no_duplicate_versions,
    batch_status,
    cdc,
    cdc_ok,
    compose,
    connector_state,
    container_cdc,
    dag_is_paused,
    ensure_connector,
    ensure_stack,
    generate,
    query,
    set_dag_paused,
    settle,
    start_generator,
    wait_until,
)

from cdc_pipeline.config import Settings
from cdc_pipeline.timeutil import isoformat_z, utc_now

pytestmark = pytest.mark.e2e

CONNECT_DOWN_S = int(os.environ.get("E2E_CONNECT_DOWN_SECONDS", "300"))
KILL_DELAY_S = float(os.environ.get("E2E_KILL_DELAY_SECONDS", "2.0"))


@pytest.fixture(scope="module")
def settings() -> Iterator[Settings]:
    stack = ensure_stack()
    was_paused = dag_is_paused()
    set_dag_paused(True)
    try:
        settle()  # a clean start: everything so far loaded and reconciled
        yield stack
    finally:
        for service in ("kafka", "connect", "airflow"):
            compose("up", "-d", "--wait", service, check=False, timeout=300)
        set_dag_paused(was_paused)


def start_batch_id() -> str:
    return cdc_ok("batch", "start").strip().splitlines()[-1]


def steps_until(batch_id: str, last: str) -> None:
    """Run the steps in order up to and including `last`."""
    for step in ("extract", "validate", "audit", "publish"):
        cdc_ok("batch", step, "--batch-id", batch_id)
        if step == last:
            return


def finish(
    settings: Settings, name: str, cleared_at: datetime, rolled_forward: str | None = None
) -> None:
    """Settle, check, and print the measured recovery time (it goes to docs/RESULTS.md).

    Recovery time is the one of `cdc metrics`: until the first batch that *started* after the fault
    was cleared committed. When the fault left a published batch behind there may be nothing new to
    load, so the batch that recovery rolled forward (`rolled_forward`) is timed instead.
    """
    assert connector_state(settings) == "RUNNING"
    results = settle()
    assert_no_duplicate_versions()
    recovery = json.loads(
        cdc_ok(
            "metrics",
            "--since-hours",
            "2",
            "--fault-cleared-at",
            isoformat_z(cleared_at),
            "--format",
            "json",
        )  # fmt: skip
    )["recovery_time_s"]
    what = "first later batch"
    if recovery is None and rolled_forward is not None:
        shown = json.loads(cdc_ok("batch", "show", "--batch-id", rolled_forward))
        assert shown["status"] == "COMMITTED", shown["status"]
        committed = datetime.fromisoformat(shown["committed_at"])
        recovery, what = (committed - cleared_at).total_seconds(), "rolled-forward batch"
    assert recovery is not None, "no batch committed after the fault was cleared"
    print(f"\nRECOVERY {name}: fault cleared {isoformat_z(cleared_at)}, "
          f"{what} committed after {recovery:.1f} s")  # fmt: skip
    print(f"RECONCILE {name}: " + json.dumps({r["entity"]: r["ok"] for r in results}))


def test_a_kafka_outage_during_extract(settings: Settings) -> None:
    generate(20, seed=21)
    time.sleep(10)
    batch_id = start_batch_id()
    compose("stop", "kafka")
    try:
        failed = cdc("batch", "extract", "--batch-id", batch_id)
        assert failed.returncode != 0, "extract should fail while Kafka is down"
    finally:
        compose("up", "-d", "--wait", "kafka", timeout=300)
    cleared_at = utc_now()
    assert batch_status(batch_id) == "STARTED"  # nothing moved
    ensure_connector(settings)
    finish(settings, "a: Kafka down during extract", cleared_at)
    assert batch_status(batch_id) == "ABANDONED"  # the next run's recovery dropped it


def test_connect_stopped_for_minutes_under_traffic(settings: Settings) -> None:
    traffic = start_generator(CONNECT_DOWN_S + 60, bad_rate=0.0, seed=22)
    time.sleep(20)
    compose("stop", "connect")
    time.sleep(CONNECT_DOWN_S)
    compose("start", "connect")
    wait_until(lambda: connector_state(settings) != "UNREACHABLE", 180, 5, "Connect to answer")
    ensure_connector(settings)
    cleared_at = utc_now()
    traffic.communicate(timeout=300)
    assert traffic.returncode == 0
    time.sleep(15)
    finish(settings, "b: Connect stopped under traffic", cleared_at)


def test_the_airflow_container_is_killed_around_publish(settings: Settings) -> None:
    generate(20, seed=23)
    time.sleep(10)
    started = container_cdc("batch", "start")
    assert started.returncode == 0, started.stderr[-1000:]
    batch_id = started.stdout.strip().splitlines()[-1]
    for step in ("extract", "validate", "audit"):
        done = container_cdc("batch", step, "--batch-id", batch_id)
        assert done.returncode == 0, done.stderr[-1000:]
    publish = subprocess.Popen(
        ["docker", "compose", "exec", "-T", "airflow", "/opt/cdc-venv/bin/cdc", "batch", "publish",
         "--batch-id", batch_id],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )  # fmt: skip
    time.sleep(KILL_DELAY_S)
    compose("kill", "airflow")
    publish.communicate(timeout=60)
    compose("up", "-d", "--wait", "airflow", timeout=600)
    cleared_at = utc_now()
    # Wherever the kill landed, the batch is AUDITED (nothing published), PUBLISHED or COMMITTED.
    found = batch_status(batch_id)
    assert found in ("AUDITED", "PUBLISHED", "COMMITTED"), found
    print(f"airflow was killed while the batch was {found}")
    set_dag_paused(True)  # a restarted container must not resume scheduling
    finish(settings, "c: Airflow killed around publish", cleared_at, batch_id)
    assert batch_status(batch_id) in ("COMMITTED", "ABANDONED")


def test_the_offset_commit_fails_once_after_publish(settings: Settings) -> None:
    generate(20, seed=24)
    time.sleep(10)
    batch_id = start_batch_id()
    steps_until(batch_id, "publish")
    assert batch_status(batch_id) == "PUBLISHED"
    [applied_before] = query(
        f"SELECT events_applied AS n FROM batch_metadata WHERE batch_id = '{batch_id}'"
    )
    compose("stop", "kafka")
    try:
        failed = cdc("batch", "commit", "--batch-id", batch_id)
        assert failed.returncode != 0, "the commit should fail while Kafka is down"
    finally:
        compose("up", "-d", "--wait", "kafka", timeout=300)
    cleared_at = utc_now()
    assert batch_status(batch_id) == "PUBLISHED"  # visible in the warehouse, offsets not committed
    ensure_connector(settings)
    finish(settings, "d: offset commit fails once", cleared_at, batch_id)
    assert batch_status(batch_id) == "COMMITTED"  # recovery rolled it forward, no second apply
    [applied_after] = query(
        f"SELECT events_applied AS n FROM batch_metadata WHERE batch_id = '{batch_id}'"
    )
    assert applied_after == applied_before
