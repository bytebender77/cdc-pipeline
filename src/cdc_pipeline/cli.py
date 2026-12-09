"""The `cdc` command. Logs go to stderr as JSON; stdout carries only results."""

from __future__ import annotations

import argparse
import json
import math
import os
import random
import sys
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import asdict
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, get_args

import psycopg

from cdc_pipeline import __version__
from cdc_pipeline.batch_ids import validate_batch_id
from cdc_pipeline.config import Settings, load_settings
from cdc_pipeline.connector import (
    ConnectClient,
    is_running,
    register_connector,
    render_connector_config,
)
from cdc_pipeline.contracts.compat import CompatIssue, check_registry
from cdc_pipeline.contracts.loader import load_registry
from cdc_pipeline.errors import (
    BatchNotFoundError,
    CdcError,
    ConfigError,
    ConnectorError,
    exit_code_for,
)
from cdc_pipeline.generator.seed import seed_database
from cdc_pipeline.generator.traffic import Scenario, TrafficConfig, run_traffic
from cdc_pipeline.housekeeping import purge_staging
from cdc_pipeline.kafka_io import make_event_source
from cdc_pipeline.logging_setup import configure_logging, get_logger
from cdc_pipeline.marts import build_marts
from cdc_pipeline.metrics import compute_metrics, format_report
from cdc_pipeline.monitor import alert_failures, query_slot_lag_bytes, run_monitor
from cdc_pipeline.pipeline.batch_store import JSON_COLUMNS, BatchStore
from cdc_pipeline.pipeline.steps import (
    PipelineContext,
    audit,
    commit_offsets,
    extract,
    publish,
    run_batch,
    start_batch,
    validate,
)
from cdc_pipeline.quality.gates import apply_overrides
from cdc_pipeline.rebuild import rebuild_history
from cdc_pipeline.reconcile import reconcile_entity
from cdc_pipeline.timeutil import isoformat_z, parse_iso_utc, utc_now
from cdc_pipeline.types import ENTITIES, BatchStatus
from cdc_pipeline.warehouse.factory import make_warehouse

_log = get_logger(__name__)
CONNECTOR_TEMPLATE = Path("debezium/postgres-connector.json")  # relative to the project folder


def _config_show(args: argparse.Namespace, settings: Settings) -> int:
    print(json.dumps(settings.masked(), indent=2))
    return 0


def _issue_line(issue: CompatIssue) -> str:
    versions = f"v{issue.to_version}"
    if issue.from_version is not None:
        versions = f"v{issue.from_version}->v{issue.to_version}"
    return f"{issue.severity} {issue.entity} {versions}: {issue.message}"


def _contracts_check(args: argparse.Namespace, settings: Settings) -> int:
    directory = args.dir or settings.contracts_dir
    registry = load_registry(directory)
    issues = check_registry(registry)
    for issue in issues:
        print(_issue_line(issue))
    _log.info(
        "contracts checked",
        extra={"directory": str(directory), "active": registry.active_versions()},
    )
    return 2 if any(issue.severity == "ERROR" for issue in issues) else 0


def _init_warehouse(args: argparse.Namespace, settings: Settings) -> int:
    with make_warehouse(settings) as warehouse:
        warehouse.create_tables()
    _log.info("warehouse ready", extra={"backend": settings.warehouse_backend})
    return 0


def _json_value(value: object) -> str:
    if isinstance(value, datetime) and value.tzinfo is not None:
        return isoformat_z(value)
    if isinstance(value, date):
        return value.isoformat()
    return str(value)  # Decimal stays exact


def _query(args: argparse.Namespace, settings: Settings) -> int:
    # The SQL is the user's own, not a template, so braces must survive rendering.
    sql = args.sql.replace("{", "{{").replace("}", "}}")
    with make_warehouse(settings, read_only=True) as warehouse:
        for row in warehouse.query(sql):
            print(json.dumps(row, default=_json_value))
    return 0


@contextmanager
def _pipeline(settings: Settings, kafka: bool = True) -> Iterator[PipelineContext]:
    """What one batch step needs; `kafka=False` for steps that only use the warehouse."""
    registry = load_registry(settings.contracts_dir)
    with make_warehouse(settings) as warehouse:
        source = make_event_source(settings) if kafka else None
        try:
            yield PipelineContext(settings, warehouse, registry, source)
        finally:
            if source is not None:
                source.close()


def _batch_start(args: argparse.Namespace, settings: Settings) -> int:
    with _pipeline(settings) as ctx:
        print(start_batch(ctx, args.triggered_by).batch_id)
    return 0


def _batch_extract(args: argparse.Namespace, settings: Settings) -> int:
    with _pipeline(settings) as ctx:
        extract(ctx, args.batch_id)
    return 0


def _batch_validate(args: argparse.Namespace, settings: Settings) -> int:
    with _pipeline(settings, kafka=False) as ctx:
        validate(ctx, args.batch_id, args.allow_gates)
    return 0


def _batch_audit(args: argparse.Namespace, settings: Settings) -> int:
    with _pipeline(settings, kafka=False) as ctx:
        audit(ctx, args.batch_id)
    return 0


def _batch_publish(args: argparse.Namespace, settings: Settings) -> int:
    with _pipeline(settings, kafka=False) as ctx:
        publish(ctx, args.batch_id)
    return 0


def _run_batch(args: argparse.Namespace, settings: Settings) -> int:
    with _pipeline(settings) as ctx:
        print(run_batch(ctx, args.triggered_by, args.allow_gates).batch_id)
    return 0


def _build_marts(args: argparse.Namespace, settings: Settings) -> int:
    with _pipeline(settings, kafka=False) as ctx:
        batch_id = args.batch_id
        if batch_id is None:
            committed = ctx.store.recent(1, [BatchStatus.COMMITTED])
            if not committed:
                raise BatchNotFoundError("no batch has been committed yet")
            batch_id = committed[0].batch_id
        else:
            ctx.store.get(batch_id)  # must exist
        print(build_marts(ctx.warehouse, ctx.now_fn(), batch_id))
    return 0


def _monitor(args: argparse.Namespace, settings: Settings) -> int:
    def slot_lag() -> int | None:
        with _source_connection(settings) as conn:
            return query_slot_lag_bytes(conn, settings.replication_slot_name)

    with _pipeline(settings, kafka=True) as ctx:
        assert ctx.source is not None
        connect = ConnectClient(settings.connect_url)
        results = run_monitor(settings, ctx.warehouse, ctx.source, connect, slot_lag, utc_now())
    for result in results:
        print(json.dumps(result.to_dict()))
    failed = alert_failures(results, settings.alert_webhook_url)
    return 3 if args.fail_on_alert and failed else 0


def _housekeeping(args: argparse.Namespace, settings: Settings) -> int:
    with _pipeline(settings, kafka=False) as ctx:
        print(json.dumps(purge_staging(ctx.warehouse, utc_now(), settings.staging_retention_days)))
    return 0


def _metrics(args: argparse.Namespace, settings: Settings) -> int:
    now = utc_now()
    with make_warehouse(settings, read_only=True) as warehouse:
        report = compute_metrics(
            warehouse, now - timedelta(hours=args.since_hours), now, args.fault_cleared_at
        )
    print(format_report(report, args.format))
    return 0


def _reconcile(args: argparse.Namespace, settings: Settings) -> int:
    registry = load_registry(settings.contracts_dir)
    entities = [args.entity] if args.entity else list(ENTITIES)
    results = []
    with _source_connection(settings) as conn, make_warehouse(settings, read_only=True) as wh:
        for entity in entities:
            results.append(reconcile_entity(conn, wh, registry, entity))
    for result in results:
        print(json.dumps(result.to_dict()))
    return 0 if all(r.ok for r in results) else 3


def _rebuild_history(args: argparse.Namespace, settings: Settings) -> int:
    if not args.yes:
        raise ConfigError("rebuild-history replaces the dimensions and the fact: pass --yes")
    with _pipeline(settings, kafka=False) as ctx:
        print(json.dumps(rebuild_history(ctx).to_dict()))
    return 0


def _batch_commit(args: argparse.Namespace, settings: Settings) -> int:
    with _pipeline(settings) as ctx:
        commit_offsets(ctx, args.batch_id)
    return 0


def _batch_show(args: argparse.Namespace, settings: Settings) -> int:
    with make_warehouse(settings, read_only=True) as warehouse:
        row = BatchStore(warehouse).get(args.batch_id).to_row()
    for column in JSON_COLUMNS:  # nested JSON reads better than JSON inside a string
        if row[column] is not None:
            row[column] = json.loads(row[column])
    print(json.dumps(row, default=_json_value, indent=2))
    return 0


def _connector_register(args: argparse.Namespace, settings: Settings) -> int:
    config = render_connector_config(CONNECTOR_TEMPLATE, os.environ)
    client = ConnectClient(settings.connect_url)
    status = register_connector(client, settings.connector_name, config)
    print(json.dumps(status, indent=2))
    if not is_running(status):
        raise ConnectorError(f"connector {settings.connector_name} is not running")
    return 0


def _connector_status(args: argparse.Namespace, settings: Settings) -> int:
    status = ConnectClient(settings.connect_url).connector_status(settings.connector_name)
    print(json.dumps(status, indent=2))
    return 0


def _connector_restart(args: argparse.Namespace, settings: Settings) -> int:
    ConnectClient(settings.connect_url).restart_connector(settings.connector_name)
    return 0


@contextmanager
def _source_connection(settings: Settings) -> Iterator[psycopg.Connection[Any]]:
    """Autocommit, so each `conn.transaction()` block is one real transaction."""
    dsn = settings.source_dsn()
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            yield conn
    except psycopg.Error as exc:
        raise CdcError(f"source database: {exc}") from exc


def _seed(args: argparse.Namespace, settings: Settings) -> int:
    with _source_connection(settings) as conn:
        try:
            counts = seed_database(
                conn, args.customers, args.products, args.orders, random.Random(args.seed)
            )
        except ValueError as exc:
            raise ConfigError(str(exc)) from exc
    print(json.dumps(counts))
    return 0


def _generate(args: argparse.Namespace, settings: Settings) -> int:
    config = TrafficConfig(
        rate_per_second=args.rate,
        duration_seconds=args.duration,
        bad_data_rate=args.bad_rate,
        scenario=args.scenario,
        seed=args.seed,
        manifest_path=args.manifest,
    )
    with _source_connection(settings) as conn:
        summary = run_traffic(conn, config)
    result = asdict(summary)
    result["started_at"] = isoformat_z(summary.started_at)
    result["finished_at"] = isoformat_z(summary.finished_at)
    print(json.dumps(result))
    return 0


def _count(text: str) -> int:
    value = int(text)
    if value < 0:
        raise argparse.ArgumentTypeError("must be 0 or more")
    return value


def _rate(text: str) -> float:
    value = float(text)
    if not (math.isfinite(value) and value > 0):
        raise argparse.ArgumentTypeError("must be more than 0")
    return value


def _fraction(text: str) -> float:
    value = float(text)
    if not 0 <= value <= 1:
        raise argparse.ArgumentTypeError("must be between 0 and 1")
    return value


def _hours(text: str) -> float:
    value = float(text)
    if not (math.isfinite(value) and value > 0):
        raise argparse.ArgumentTypeError("must be more than 0")
    return value


def _timestamp(text: str) -> datetime:
    try:
        return parse_iso_utc(text)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"{text!r} is not an ISO 8601 time with an offset, e.g. 2026-12-09T10:00:00Z"
        ) from exc


def _gate_ids(text: str) -> frozenset[str]:
    """`G8,G9` from the command line; an empty string means no overrides."""
    ids = frozenset(part.strip() for part in text.split(",") if part.strip())
    try:
        apply_overrides([], ids)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc
    return ids


def _add_generator_commands(
    commands: argparse._SubParsersAction[argparse.ArgumentParser],
) -> None:
    seed = commands.add_parser("seed", help="insert valid starting rows into the source database")
    seed.add_argument("--customers", type=_count, default=200)
    seed.add_argument("--products", type=_count, default=50)
    seed.add_argument("--orders", type=_count, default=500)
    seed.add_argument("--seed", type=int, default=42)
    seed.set_defaults(handler=_seed)

    defaults = TrafficConfig()
    generate = commands.add_parser("generate", help="run traffic against the source database")
    generate.add_argument("--rate", type=_rate, default=defaults.rate_per_second)
    generate.add_argument("--duration", type=_count, default=defaults.duration_seconds)
    generate.add_argument("--bad-rate", type=_fraction, default=defaults.bad_data_rate)
    generate.add_argument("--scenario", choices=get_args(Scenario), default=defaults.scenario)
    generate.add_argument("--seed", type=int, default=defaults.seed)
    generate.add_argument("--manifest", type=Path, default=defaults.manifest_path)
    generate.set_defaults(handler=_generate)


def _add_batch_commands(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    batch = commands.add_parser("batch", help="run one step of a batch")
    steps = batch.add_subparsers(dest="batch_command", required=True)
    start = steps.add_parser("start", help="recover, plan offsets, print the new batch id")
    start.add_argument("--triggered-by", default="cli")
    start.set_defaults(handler=_batch_start)
    for name, handler, text in (
        ("extract", _batch_extract, "copy the planned events into raw_cdc_events"),
        ("audit", _batch_audit, "check the staged batch against the raw data and history"),
        ("publish", _batch_publish, "apply the batch to the dimensions and facts"),
        ("commit", _batch_commit, "commit the offsets of a published batch"),
        ("show", _batch_show, "print the batch_metadata row"),
    ):
        step = steps.add_parser(name, help=text)
        step.add_argument("--batch-id", required=True, type=validate_batch_id)
        step.set_defaults(handler=handler)
    check = steps.add_parser("validate", help="check events against contracts and batch gates")
    check.add_argument("--batch-id", required=True, type=validate_batch_id)
    check.add_argument("--allow-gates", type=_gate_ids, default="", metavar="G8,G9")
    check.set_defaults(handler=_batch_validate)


def _add_connector_commands(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    connector = commands.add_parser("connector", help="manage the Debezium connector")
    actions = connector.add_subparsers(dest="connector_command", required=True)
    for name, handler, text in (
        ("register", _connector_register, "create or update the connector, print its status"),
        ("status", _connector_status, "print the connector status"),
        ("restart", _connector_restart, "restart the connector and its tasks"),
    ):
        actions.add_parser(name, help=text).set_defaults(handler=handler)


def _add_ops_commands(commands: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    metrics = commands.add_parser("metrics", help="latency, throughput and quarantine rate")
    metrics.add_argument("--since-hours", type=_hours, default=24.0)
    metrics.add_argument("--fault-cleared-at", type=_timestamp, metavar="ISO8601")
    metrics.add_argument("--format", choices=("text", "markdown", "json"), default="text")
    metrics.set_defaults(handler=_metrics)
    reconcile = commands.add_parser(
        "reconcile", help="compare the source database with the warehouse"
    )
    reconcile.add_argument("--entity", choices=ENTITIES)
    reconcile.set_defaults(handler=_reconcile)
    rebuild = commands.add_parser(
        "rebuild-history", help="rebuild dimensions and fact from raw events"
    )
    rebuild.add_argument("--yes", action="store_true", help="confirm that the tables are replaced")
    rebuild.set_defaults(handler=_rebuild_history)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="cdc", description="cdc-pipeline command line")
    parser.add_argument("--version", action="version", version=__version__)
    commands = parser.add_subparsers(dest="command")

    config = commands.add_parser("config", help="inspect configuration")
    config_commands = config.add_subparsers(dest="config_command", required=True)
    show = config_commands.add_parser("show", help="print settings with secrets masked")
    show.set_defaults(handler=_config_show)

    contracts = commands.add_parser("contracts", help="inspect data contracts")
    contract_commands = contracts.add_subparsers(dest="contracts_command", required=True)
    check = contract_commands.add_parser("check", help="check contract versions and tables")
    check.add_argument("--dir", type=Path, help="contracts folder (default: CONTRACTS_DIR)")
    check.set_defaults(handler=_contracts_check)

    init = commands.add_parser("init-warehouse", help="create the warehouse tables if missing")
    init.set_defaults(handler=_init_warehouse)
    query = commands.add_parser("query", help="run read-only SQL on the warehouse")
    query.add_argument("sql", metavar="SQL")
    query.set_defaults(handler=_query)

    _add_batch_commands(commands)
    run = commands.add_parser("run-batch", help="run every step of one batch in this process")
    run.add_argument("--triggered-by", default="cli")
    run.add_argument("--allow-gates", type=_gate_ids, default="", metavar="G8,G9")
    run.set_defaults(handler=_run_batch)
    monitor = commands.add_parser("monitor", help="run the M1 to M6 checks and alert on failures")
    monitor.add_argument("--fail-on-alert", action="store_true")
    monitor.set_defaults(handler=_monitor)
    housekeeping = commands.add_parser("housekeeping", help="delete old staging rows")
    housekeeping.set_defaults(handler=_housekeeping)
    marts = commands.add_parser("build-marts", help="rebuild the revenue mart")
    marts.add_argument("--batch-id", type=validate_batch_id)
    marts.set_defaults(handler=_build_marts)
    _add_ops_commands(commands)
    _add_connector_commands(commands)
    _add_generator_commands(commands)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:  # --version, --help and usage errors
        return exc.code if isinstance(exc.code, int) else 2
    if args.command is None:
        parser.print_help(sys.stderr)
        return 2

    configure_logging()
    try:
        settings = load_settings()
        configure_logging(settings.log_level)
        code: int = args.handler(args, settings)
        return code
    except CdcError as exc:
        _log.error(str(exc), extra={"error_type": type(exc).__name__})
        return exit_code_for(exc)
