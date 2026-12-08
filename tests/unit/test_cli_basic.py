from __future__ import annotations

import json

import pytest

from cdc_pipeline import __version__
from cdc_pipeline.cli import main
from cdc_pipeline.config import Settings


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in Settings.__dataclass_fields__:
        monkeypatch.delenv(name.upper(), raising=False)


def test_version(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["--version"]) == 0
    assert capsys.readouterr().out.strip() == __version__


def test_config_show_masks_secrets(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("SOURCE_DB_PASSWORD", "hunter2-source")
    monkeypatch.setenv("DEBEZIUM_DB_PASSWORD", "hunter2-dbz")
    assert main(["config", "show"]) == 0
    out = capsys.readouterr().out
    shown = json.loads(out)
    assert shown["source_db_password"] == "***"
    assert shown["debezium_db_password"] == "***"
    assert "hunter2" not in out


def test_config_error_exits_2_with_json_log(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("MAX_EVENTS_PER_PARTITION", "many")
    assert main(["config", "show"]) == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    line = json.loads(captured.err.strip())
    assert line["level"] == "ERROR"
    assert line["error_type"] == "ConfigError"


@pytest.mark.parametrize("argv", [[], ["config"], ["nonsense"]])
def test_usage_errors_exit_2(argv: list[str], capsys: pytest.CaptureFixture[str]) -> None:
    assert main(argv) == 2
    assert capsys.readouterr().out == ""
