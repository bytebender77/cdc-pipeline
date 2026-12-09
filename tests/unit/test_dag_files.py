"""The DAG files against DESIGN §15. Airflow is not installed here, so they are read with `ast`."""

from __future__ import annotations

import ast
import re
import shlex
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from cdc_pipeline.cli import build_parser

DAGS = Path(__file__).resolve().parents[2] / "dags"
CDC = "/opt/cdc-venv/bin/cdc"
BATCH_ID = "b_20261209T101500_3fa9c2"


@dataclass
class Task:
    task_id: str
    variable: str
    args: dict[str, Any]


@dataclass
class DagFile:
    path: Path
    tree: ast.Module
    dag: dict[str, Any]
    tasks: list[Task]
    chain: list[str]


def evaluate(node: ast.expr, names: dict[str, Any]) -> Any:
    """Constants, names, `+` on strings, lists, dicts and `timedelta(...)` as seconds."""
    if isinstance(node, ast.Constant):
        return node.value
    if isinstance(node, ast.Name):
        return names.get(node.id, node.id)  # an imported name stands for itself
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return evaluate(node.left, names) + evaluate(node.right, names)
    if isinstance(node, ast.List):
        return [evaluate(item, names) for item in node.elts]
    if isinstance(node, ast.Dict):
        return {
            evaluate(k, names): evaluate(v, names)
            for k, v in zip(node.keys, node.values, strict=True)
            if k
        }
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
        keywords = {k.arg: evaluate(k.value, names) for k in node.keywords}
        if node.func.id == "timedelta":
            return keywords.get("seconds", 0) + 60 * keywords.get("minutes", 0)
        if node.func.id == "datetime":
            return tuple(evaluate(a, names) for a in node.args) + (keywords.get("tzinfo"),)
    if isinstance(node, ast.Attribute):
        return node.attr  # timezone.utc and the like
    raise AssertionError(f"cannot read {ast.dump(node)[:80]}")


def flatten(node: ast.expr) -> list[str]:
    """`a >> b >> c` as ["a", "b", "c"]."""
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.RShift):
        return [*flatten(node.left), *flatten(node.right)]
    assert isinstance(node, ast.Name)
    return [node.id]


def load(name: str) -> DagFile:
    path = DAGS / f"{name}.py"
    tree = ast.parse(path.read_text())
    names: dict[str, Any] = {}
    for stmt in tree.body:
        if isinstance(stmt, ast.Assign) and isinstance(stmt.targets[0], ast.Name):
            names[stmt.targets[0].id] = evaluate(stmt.value, names)
    dag: dict[str, Any] = {}
    tasks: list[Task] = []
    chain: list[str] = []
    for stmt in tree.body:
        if not isinstance(stmt, ast.With):
            continue
        call = stmt.items[0].context_expr
        assert isinstance(call, ast.Call) and getattr(call.func, "id", "") == "DAG"
        dag = {
            k.arg: evaluate(k.value, names) if k.arg != "default_args" else {}
            for k in call.keywords
        }
        for inner in stmt.body:
            if isinstance(inner, ast.Assign) and isinstance(inner.value, ast.Call):
                args = {k.arg: evaluate(k.value, names) for k in inner.value.keywords}
                assert isinstance(inner.targets[0], ast.Name)
                tasks.append(Task(args["task_id"], inner.targets[0].id, args))
            elif isinstance(inner, ast.Expr):
                chain = flatten(inner.value)
    return DagFile(path, tree, dag, tasks, chain)


@pytest.fixture(scope="module", params=["cdc_load", "cdc_monitor", "cdc_housekeeping"])
def dag_file(request: pytest.FixtureRequest) -> DagFile:
    return load(request.param)


def test_dag_ids_and_schedules() -> None:
    found = {
        name: (load(name).dag["dag_id"], load(name).dag["schedule"])
        for name in ("cdc_load", "cdc_monitor", "cdc_housekeeping")
    }
    assert found == {
        "cdc_load": ("cdc_load", "*/5 * * * *"),
        "cdc_monitor": ("cdc_monitor", "*/15 * * * *"),
        "cdc_housekeeping": ("cdc_housekeeping", "@daily"),
    }


def test_settings_every_dag_shares(dag_file: DagFile) -> None:
    assert dag_file.dag["max_active_runs"] == 1
    assert dag_file.dag["catchup"] is False
    assert dag_file.dag["tags"] == ["cdc"]
    assert dag_file.dag["start_date"][:3] == (2026, 1, 1)
    assert dag_file.dag["dag_id"] == dag_file.path.stem
    assert all(t.args["pool"] == "warehouse_pool" for t in dag_file.tasks)


def test_load_tasks_in_order() -> None:
    dag = load("cdc_load")
    assert [t.task_id for t in dag.tasks] == [
        "start_batch", "extract", "validate", "audit", "publish", "commit_offsets", "build_marts",
    ]  # fmt: skip
    assert dag.chain == [t.variable for t in dag.tasks]  # linear, in this order


def test_retries_delays_and_timeouts() -> None:
    table = {  # task: (retries, retry_delay_s, exponential, timeout_s)
        "start_batch": (2, 30, False, 300),
        "extract": (3, 30, True, 600),
        "validate": (0, None, False, 600),
        "audit": (0, None, False, 600),
        "publish": (2, 60, False, 900),
        "commit_offsets": (5, 30, True, 300),
        "build_marts": (2, 60, False, 600),
    }
    found = {
        t.task_id: (
            t.args["retries"],
            t.args.get("retry_delay"),
            t.args.get("retry_exponential_backoff", False),
            t.args["execution_timeout"],
        )
        for t in load("cdc_load").tasks
    }
    assert found == table
    assert [(t.args["retries"]) for t in load("cdc_monitor").tasks] == [0]
    assert [(t.args["retries"]) for t in load("cdc_housekeeping").tasks] == [1]


def test_only_extract_skips_on_exit_99_and_only_start_pushes_xcom() -> None:
    tasks = {t.task_id: t for t in load("cdc_load").tasks}
    assert tasks["extract"].args["skip_on_exit_code"] == 99
    assert [n for n, t in tasks.items() if "skip_on_exit_code" in t.args] == ["extract"]
    assert tasks["start_batch"].args["do_xcom_push"] is True


def render(command: str) -> list[str]:
    command = re.sub(r"\{\{\s*ti\.xcom_pull[^}]*\}\}", BATCH_ID, command)
    command = re.sub(r"\{\{\s*run_id\s*\}\}", "scheduled__2026-12-09T10:15:00", command)
    command = re.sub(r"\{\{\s*var\.value[^}]*\}\}", "", command)
    assert "{{" not in command, command
    return shlex.split(command)


def test_every_command_is_a_real_cdc_command(dag_file: DagFile) -> None:
    for task in dag_file.tasks:
        argv = render(task.args["bash_command"])
        assert argv[0] == CDC, task.task_id
        try:
            build_parser().parse_args(argv[1:])
        except SystemExit:
            pytest.fail(f"{task.task_id}: `{' '.join(argv)}` is not accepted by cdc")


def test_commands_match_design() -> None:
    commands = {t.task_id: t.args["bash_command"] for t in load("cdc_load").tasks}
    bid = "{{ ti.xcom_pull(task_ids='start_batch') }}"
    assert commands == {
        "start_batch": f'{CDC} batch start --triggered-by "{{{{ run_id }}}}"',
        "extract": f'{CDC} batch extract --batch-id "{bid}"',
        "validate": f'{CDC} batch validate --batch-id "{bid}" '
        "--allow-gates \"{{ var.value.get('cdc_allow_gates', '') }}\"",
        "audit": f'{CDC} batch audit --batch-id "{bid}"',
        "publish": f'{CDC} batch publish --batch-id "{bid}"',
        "commit_offsets": f'{CDC} batch commit --batch-id "{bid}"',
        "build_marts": f'{CDC} build-marts --batch-id "{bid}"',
    }
    assert [t.args["bash_command"] for t in load("cdc_monitor").tasks] == [
        f"{CDC} monitor --fail-on-alert"
    ]
    assert [t.args["bash_command"] for t in load("cdc_housekeeping").tasks] == [
        f"{CDC} housekeeping"
    ]


def test_dag_files_import_nothing_of_ours_and_use_only_stdlib_for_alerts(dag_file: DagFile) -> None:
    modules = set()
    for node in ast.walk(dag_file.tree):
        if isinstance(node, ast.Import):
            modules |= {a.name.split(".")[0] for a in node.names}
        elif isinstance(node, ast.ImportFrom) and node.module:
            modules.add(node.module.split(".")[0])
    assert "cdc_pipeline" not in modules
    assert modules <= {"airflow", *sys.stdlib_module_names}
    functions = {n.name for n in ast.walk(dag_file.tree) if isinstance(n, ast.FunctionDef)}
    assert "notify_failure" in functions
