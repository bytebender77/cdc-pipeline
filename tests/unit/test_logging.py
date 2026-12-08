from __future__ import annotations

import json
from typing import Any

import pytest

from cdc_pipeline.logging_setup import configure_logging, get_logger, log_context


def _lines(text: str) -> list[dict[str, Any]]:
    return [json.loads(line) for line in text.strip().splitlines()]


def test_log_context_adds_fields(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging()
    with log_context(batch_id="b"):
        get_logger("test").info("hello %s", "there", extra={"events": 3})
    captured = capsys.readouterr()
    assert captured.out == ""
    (line,) = _lines(captured.err)
    assert line["batch_id"] == "b"
    assert line["events"] == 3
    assert line["msg"] == "hello there"
    assert line["level"] == "INFO"
    assert line["logger"] == "test"
    assert line["ts"].endswith("Z")


def test_context_nests_and_is_removed(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging()
    log = get_logger("test")
    with log_context(batch_id="b"):
        with log_context(step="extract"):
            log.info("inner")
        log.info("outer")
    log.info("outside")
    inner, outer, outside = _lines(capsys.readouterr().err)
    assert (inner["batch_id"], inner["step"]) == ("b", "extract")
    assert outer["batch_id"] == "b" and "step" not in outer
    assert "batch_id" not in outside


def test_configure_twice_does_not_duplicate_lines(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging()
    configure_logging("DEBUG")
    get_logger("test").debug("once")
    assert len(_lines(capsys.readouterr().err)) == 1


def test_exception_is_included(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging()
    try:
        raise ValueError("boom")
    except ValueError:
        get_logger("test").exception("failed")
    (line,) = _lines(capsys.readouterr().err)
    assert "ValueError: boom" in line["exc_info"]
