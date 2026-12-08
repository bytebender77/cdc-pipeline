"""The `cdc` command. Logs go to stderr as JSON; stdout carries only results.

Later phases add their subcommands to `build_parser`.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence

from cdc_pipeline import __version__
from cdc_pipeline.config import Settings, load_settings
from cdc_pipeline.errors import CdcError, exit_code_for
from cdc_pipeline.logging_setup import configure_logging, get_logger

_log = get_logger(__name__)


def _config_show(args: argparse.Namespace, settings: Settings) -> int:
    print(json.dumps(settings.masked(), indent=2))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="cdc", description="cdc-pipeline command line")
    parser.add_argument("--version", action="version", version=__version__)
    commands = parser.add_subparsers(dest="command")

    config = commands.add_parser("config", help="inspect configuration")
    config_commands = config.add_subparsers(dest="config_command", required=True)
    show = config_commands.add_parser("show", help="print settings with secrets masked")
    show.set_defaults(handler=_config_show)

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
