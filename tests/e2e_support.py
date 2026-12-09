"""Helpers for the end-to-end tests: docker compose, the `cdc` command, and polling.

The tests run on the host with the settings of `.env` loaded (`make test-e2e`). The compose
file is the one of the project; set ENV_FILE to point compose at another settings file.
"""

from __future__ import annotations

import json
import os
import random
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import psycopg
import pytest

from cdc_pipeline.config import Settings, load_settings
from cdc_pipeline.connector import (
    ConnectClient,
    is_running,
    register_connector,
    render_connector_config,
)
from cdc_pipeline.generator.seed import seed_database
from cdc_pipeline.kafka_io import make_event_source

ROOT = Path(__file__).resolve().parents[1]
CDC = str(Path(sys.executable).with_name("cdc"))
CONTAINER_CDC = "/opt/cdc-venv/bin/cdc"  # inside the airflow container
CONNECTOR_TEMPLATE = ROOT / "debezium" / "postgres-connector.json"
IN_FLIGHT = "('STARTED','EXTRACTED','STAGED','AUDITED','PUBLISHED')"


def run(cmd: list[str], timeout: float = 600) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd, capture_output=True, text=True, timeout=timeout, check=False, cwd=ROOT
    )


def compose(
    *args: str, timeout: float = 300, check: bool = True
) -> subprocess.CompletedProcess[str]:
    prefix = ["docker", "compose"]
    if "ENV_FILE" in os.environ:
        prefix += ["--env-file", os.environ["ENV_FILE"]]
    done = run([*prefix, *args], timeout)
    if check:
        assert done.returncode == 0, f"docker compose {' '.join(args)}: {done.stderr[-1500:]}"
    return done


def cdc(*args: str, timeout: float = 900) -> subprocess.CompletedProcess[str]:
    return run([CDC, *args], timeout)


def cdc_ok(*args: str, timeout: float = 900) -> str:
    done = cdc(*args, timeout=timeout)
    assert (
        done.returncode == 0
    ), f"cdc {' '.join(args)} exited {done.returncode}: {done.stderr[-1500:]}"
    return done.stdout


def container_cdc(*args: str, timeout: float = 600) -> subprocess.CompletedProcess[str]:
    """`cdc` inside the airflow container, with the container's own settings."""
    return compose("exec", "-T", "airflow", CONTAINER_CDC, *args, timeout=timeout, check=False)


def wait_until(
    predicate: Callable[[], bool],
    timeout_s: float,
    interval_s: float = 5.0,
    what: str = "condition",
) -> None:
    deadline = time.monotonic() + timeout_s
    while True:
        if predicate():
            return
        if time.monotonic() >= deadline:
            pytest.fail(f"gave up waiting {timeout_s:.0f} s for {what}")
        time.sleep(interval_s)


def query(sql: str) -> list[dict[str, Any]]:
    return [json.loads(line) for line in cdc_ok("query", sql).splitlines()]


def service_running(name: str) -> bool:
    return bool(compose("ps", "--status", "running", "-q", name, check=False).stdout.strip())


def dag_is_paused(dag_id: str = "cdc_load") -> bool:
    out = compose("exec", "-T", "airflow", "airflow", "dags", "list", "-o", "json").stdout
    for dag in json.loads(out[out.index("[") :]):
        if dag["dag_id"] == dag_id:
            return bool(dag["is_paused"])
    raise AssertionError(f"{dag_id} is not known to Airflow")


def set_dag_paused(paused: bool, dag_id: str = "cdc_load") -> None:
    action = "pause" if paused else "unpause"
    compose("exec", "-T", "airflow", "airflow", "dags", action, dag_id)


def get_variable(name: str) -> str | None:
    done = compose("exec", "-T", "airflow", "airflow", "variables", "get", name, check=False)
    text = (done.stdout + done.stderr).strip()
    if done.returncode != 0 or "does not exist" in text:
        return None
    return text.splitlines()[-1]


def set_variable(name: str, value: str | None) -> None:
    """Set an Airflow Variable, or delete it when `value` is None."""
    if value is None:
        compose("exec", "-T", "airflow", "airflow", "variables", "delete", name, check=False)
    else:
        compose("exec", "-T", "airflow", "airflow", "variables", "set", name, value)


def consumer_lag(settings: Settings) -> int:
    source = make_event_source(settings)
    try:
        return sum(p.lag for p in source.lag(settings.topics))
    finally:
        source.close()


def in_flight_batches() -> int:
    [row] = query(f"SELECT COUNT(*) AS n FROM batch_metadata WHERE status IN {IN_FLIGHT}")
    return int(row["n"])


def batch_status(batch_id: str) -> str:
    return str(json.loads(cdc_ok("batch", "show", "--batch-id", batch_id))["status"])


def connector_state(settings: Settings) -> str:
    try:
        status = ConnectClient(settings.connect_url).connector_status(settings.connector_name)
    except Exception:
        return "UNREACHABLE"
    states = [status["connector"]["state"], *(t["state"] for t in status.get("tasks", []))]
    return "RUNNING" if is_running(status) else ",".join(states)


def ensure_connector(settings: Settings) -> None:
    """Register the connector, or restart it if a task failed, and wait until it runs."""
    client = ConnectClient(settings.connect_url)

    def running() -> bool:
        state = connector_state(settings)
        if "FAILED" in state:
            client.restart_connector(settings.connector_name)
        return state == "RUNNING"

    config = render_connector_config(CONNECTOR_TEMPLATE, os.environ)
    wait_until(lambda: _try_register(client, settings, config), 120, 5, "the connector to register")
    wait_until(running, 180, 5, "the connector to run")


def _try_register(client: ConnectClient, settings: Settings, config: dict[str, str]) -> bool:
    try:
        return is_running(register_connector(client, settings.connector_name, config))
    except Exception:
        return False


def ensure_stack(*services: str) -> Settings:
    """Skip the test unless the compose services run; seed an empty source; run the connector."""
    for service in services or ("postgres", "kafka", "connect", "airflow"):
        if not service_running(service):
            pytest.skip(f"the {service} container is not running (make up)")
    settings = load_settings()
    cdc_ok("init-warehouse")
    with psycopg.connect(settings.source_dsn(), autocommit=True, connect_timeout=5) as conn:
        found = conn.execute("SELECT count(*) FROM customers").fetchone()
        if found is not None and found[0] == 0:
            seed_database(conn, 200, 50, 500, random.Random(42))
    ensure_connector(settings)
    return settings


def run_until_empty(max_rounds: int = 12) -> list[str]:
    """Run batches until one finds nothing to do; returns the ids of the batches that did work."""
    worked: list[str] = []
    for _ in range(max_rounds):
        batch_id = cdc_ok("run-batch").strip().splitlines()[-1]
        if batch_status(batch_id) == "EMPTY":
            return worked
        worked.append(batch_id)
    pytest.fail(f"still finding events after {max_rounds} batches")


def reconcile() -> tuple[int, list[dict[str, Any]]]:
    done = cdc("reconcile")
    return done.returncode, [json.loads(line) for line in done.stdout.splitlines()]


def settle(timeout_s: float = 240) -> list[dict[str, Any]]:
    """Load what is in Kafka and reconcile, until clean (Debezium may still be catching up)."""
    last: list[dict[str, Any]] = []

    def clean() -> bool:
        nonlocal last
        run_until_empty()
        code, last = reconcile()
        return code == 0

    wait_until(clean, timeout_s, 10, "reconcile to come out clean")
    return last


def assert_no_duplicate_versions() -> None:
    assert (
        query(
            "SELECT customer_id FROM dim_customer_scd2 GROUP BY customer_id "
            "HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1"
        )
        == []
    )
    assert (
        query(
            "SELECT product_id FROM dim_product_scd2 GROUP BY product_id "
            "HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1"
        )
        == []
    )
    assert (
        query("SELECT customer_sk FROM dim_customer_scd2 GROUP BY customer_sk HAVING COUNT(*) > 1")
        == []
    )
    assert query("SELECT order_id FROM fact_orders GROUP BY order_id HAVING COUNT(*) > 1") == []


def _generator_command(
    seconds: int, bad_rate: float, seed: int, manifest: Path | None
) -> list[str]:
    command = [CDC, "generate", "--rate", "5", "--duration", str(seconds)]
    command += ["--bad-rate", str(bad_rate), "--seed", str(seed)]
    if manifest is not None:
        command += ["--manifest", str(manifest)]
    return command


def generate(
    seconds: int, bad_rate: float = 0.0, seed: int = 1, manifest: Path | None = None
) -> dict[str, Any]:
    """Run the traffic generator to the end; returns its summary."""
    done = run(_generator_command(seconds, bad_rate, seed, manifest), seconds + 120)
    assert done.returncode == 0, done.stderr[-1500:]
    summary: dict[str, Any] = json.loads(done.stdout)
    return summary


def start_generator(
    seconds: int, bad_rate: float = 0.0, seed: int = 1, manifest: Path | None = None
) -> subprocess.Popen[str]:
    """The generator in the background; `.communicate()` waits for it."""
    return subprocess.Popen(
        _generator_command(seconds, bad_rate, seed, manifest),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        cwd=ROOT,
    )
