from __future__ import annotations

import pytest

from cdc_pipeline.cli import build_parser, main


def test_seed_defaults_match_interfaces() -> None:
    args = build_parser().parse_args(["seed"])
    assert (args.customers, args.products, args.orders, args.seed) == (200, 50, 500, 42)


def test_generate_defaults_match_interfaces() -> None:
    args = build_parser().parse_args(["generate"])
    assert (args.rate, args.duration, args.bad_rate, args.scenario, args.seed) == (
        5.0,
        60,
        0.0,
        "steady",
        None,
    )
    assert str(args.manifest) == "data/generator_manifest.jsonl"


@pytest.mark.parametrize(
    "argv",
    [
        ["seed", "--customers", "-1"],
        ["generate", "--rate", "0"],
        ["generate", "--rate", "inf"],
        ["generate", "--duration", "-5"],
        ["generate", "--bad-rate", "2"],
        ["generate", "--scenario", "chaos"],
    ],
)
def test_bad_arguments_are_usage_errors(argv: list[str]) -> None:
    assert main(argv) == 2


def test_missing_password_is_a_config_error(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("SOURCE_DB_PASSWORD", raising=False)
    assert main(["seed"]) == 2
    assert "SOURCE_DB_PASSWORD" in capsys.readouterr().err


def test_unreachable_database_exits_1_without_leaking_the_password(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("SOURCE_DB_PASSWORD", "s3cretpw")
    monkeypatch.setenv("SOURCE_DB_HOST", "127.0.0.1")
    monkeypatch.setenv("SOURCE_DB_PORT", "1")  # nothing listens on port 1
    assert main(["seed"]) == 1
    captured = capsys.readouterr()
    assert "source database" in captured.err
    assert "s3cretpw" not in captured.err + captured.out
