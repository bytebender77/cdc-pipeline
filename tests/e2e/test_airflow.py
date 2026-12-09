"""The DAGs in the running Airflow container (`make up`, then `make test-e2e`).

`dags test` runs a real batch, so it moves the loader's offsets like a scheduled run would.
"""

from __future__ import annotations

import re
import subprocess

import pytest

pytestmark = pytest.mark.e2e

ACCEPTED = {"success", "skipped"}
TASKS = ["start_batch", "extract", "validate", "audit", "publish", "commit_offsets", "build_marts"]


def airflow(*args: str, timeout: int = 600) -> str:
    done = subprocess.run(
        ["docker", "compose", "exec", "-T", "airflow", "airflow", *args],
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    assert done.returncode == 0, done.stderr[-2000:]
    return done.stdout + done.stderr


@pytest.fixture(scope="module", autouse=True)
def airflow_is_up() -> None:
    running = subprocess.run(
        ["docker", "compose", "ps", "--status", "running", "-q", "airflow"],
        capture_output=True,
        text=True,
        check=False,
    )
    if not running.stdout.strip():
        pytest.skip("the airflow container is not running (make up)")


def test_dags_import_cleanly() -> None:
    assert "No data found" in airflow("dags", "list-import-errors")
    listing = airflow("dags", "list")
    for dag_id in ("cdc_load", "cdc_monitor", "cdc_housekeeping"):
        assert dag_id in listing


def test_the_warehouse_pool_has_one_slot() -> None:
    line = next(x for x in airflow("pools", "list").splitlines() if x.startswith("warehouse_pool"))
    assert [cell.strip() for cell in line.split("|")][:2] == ["warehouse_pool", "1"]


def test_a_dag_run_ends_with_every_task_success_or_skipped() -> None:
    output = airflow("dags", "test", "cdc_load")
    finished = re.search(r"DagRun Finished:.*run_id=(\S+?),.*state=(\w+)", output)
    assert finished is not None, output[-2000:]
    run_id, state = finished.groups()
    assert state == "success"

    table = airflow("tasks", "states-for-dag-run", "cdc_load", run_id)
    states = {}
    for line in table.splitlines():
        cells = [cell.strip() for cell in line.split("|")]
        if len(cells) > 3 and cells[2] in TASKS:
            states[cells[2]] = cells[3]
    assert list(states) == TASKS
    assert set(states.values()) <= ACCEPTED, states
