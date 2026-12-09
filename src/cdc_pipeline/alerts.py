"""Alerts: always a JSON log line, and a webhook message if one is configured."""

from __future__ import annotations

import json
import logging
import urllib.request
from collections.abc import Mapping
from typing import Any, Literal

from cdc_pipeline.logging_setup import get_logger

_log = get_logger(__name__)
_WEBHOOK_TIMEOUT_S = 5


def emit_alert(
    code: str,
    message: str,
    *,
    severity: Literal["WARNING", "CRITICAL"],
    context: Mapping[str, Any] | None = None,
    webhook_url: str | None = None,
) -> None:
    """Never raises: a broken webhook must not fail the batch that is reporting a problem."""
    details = dict(context or {})
    _log.log(
        logging.CRITICAL if severity == "CRITICAL" else logging.WARNING,
        message,
        extra={"alert": True, "code": code, "severity": severity, "context": details},
    )
    if not webhook_url:
        return
    try:
        text = f"[{severity}] {code}: {message}"
        request = urllib.request.Request(
            webhook_url,
            data=json.dumps({"text": text}).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(request, timeout=_WEBHOOK_TIMEOUT_S):
            pass
    except Exception as exc:
        # The URL is a secret and some errors quote it, so only the error type is logged.
        _log.warning("alert webhook failed", extra={"code": code, "error_type": type(exc).__name__})
