"""One CDC batch every five minutes (docs/DESIGN.md §15). No business logic lives here."""

import json
import os
import urllib.request
from datetime import UTC, datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

CDC = "/opt/cdc-venv/bin/cdc"
POOL = "warehouse_pool"
BID = "{{ ti.xcom_pull(task_ids='start_batch') }}"


def notify_failure(context):
    """Log the failure and, if ALERT_WEBHOOK_URL is set, post it. Never raises."""
    task = context["task_instance"]
    text = f"[CRITICAL] cdc_load: task {task.task_id} failed in run {context['run_id']}"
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
    dag_id="cdc_load",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["cdc"],
    default_args={"on_failure_callback": notify_failure},
) as dag:
    start_batch = BashOperator(
        task_id="start_batch",
        bash_command=CDC + ' batch start --triggered-by "{{ run_id }}"',
        do_xcom_push=True,
        pool=POOL,
        retries=2,
        retry_delay=timedelta(seconds=30),
        execution_timeout=timedelta(minutes=5),
    )
    extract = BashOperator(
        task_id="extract",
        bash_command=CDC + ' batch extract --batch-id "' + BID + '"',
        skip_on_exit_code=99,
        pool=POOL,
        retries=3,
        retry_delay=timedelta(seconds=30),
        retry_exponential_backoff=True,
        execution_timeout=timedelta(minutes=10),
    )
    validate = BashOperator(
        task_id="validate",
        bash_command=CDC
        + ' batch validate --batch-id "'
        + BID
        + "\" --allow-gates \"{{ var.value.get('cdc_allow_gates', '') }}\"",
        pool=POOL,
        retries=0,
        execution_timeout=timedelta(minutes=10),
    )
    audit = BashOperator(
        task_id="audit",
        bash_command=CDC + ' batch audit --batch-id "' + BID + '"',
        pool=POOL,
        retries=0,
        execution_timeout=timedelta(minutes=10),
    )
    publish = BashOperator(
        task_id="publish",
        bash_command=CDC + ' batch publish --batch-id "' + BID + '"',
        pool=POOL,
        retries=2,
        retry_delay=timedelta(seconds=60),
        execution_timeout=timedelta(minutes=15),
    )
    commit_offsets = BashOperator(
        task_id="commit_offsets",
        bash_command=CDC + ' batch commit --batch-id "' + BID + '"',
        pool=POOL,
        retries=5,
        retry_delay=timedelta(seconds=30),
        retry_exponential_backoff=True,
        execution_timeout=timedelta(minutes=5),
    )
    build_marts = BashOperator(
        task_id="build_marts",
        bash_command=CDC + ' build-marts --batch-id "' + BID + '"',
        pool=POOL,
        retries=2,
        retry_delay=timedelta(seconds=60),
        execution_timeout=timedelta(minutes=10),
    )

    start_batch >> extract >> validate >> audit >> publish >> commit_offsets >> build_marts
