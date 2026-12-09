"""The M1 to M6 checks every 15 minutes (docs/DESIGN.md §15). Red means a check failed."""

import json
import os
import urllib.request
from datetime import UTC, datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

CDC = "/opt/cdc-venv/bin/cdc"
POOL = "warehouse_pool"


def notify_failure(context):
    """Log the failure and, if ALERT_WEBHOOK_URL is set, post it. Never raises."""
    task = context["task_instance"]
    text = f"[CRITICAL] cdc_monitor: task {task.task_id} failed in run {context['run_id']}"
    print(json.dumps({"alert": True, "severity": "CRITICAL", "message": text}))
    url = os.environ.get("ALERT_WEBHOOK_URL")
    if not url:
        return
    try:
        request = urllib.request.Request(
            url,
            data=json.dumps({"text": text}).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        urllib.request.urlopen(request, timeout=5).close()
    except Exception as exc:
        print(f"alert webhook failed: {type(exc).__name__}")


with DAG(
    dag_id="cdc_monitor",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["cdc"],
    default_args={"on_failure_callback": notify_failure},
) as dag:
    monitor = BashOperator(
        task_id="monitor",
        bash_command=CDC + " monitor --fail-on-alert",
        pool=POOL,
        retries=0,
    )
