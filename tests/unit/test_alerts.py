from __future__ import annotations

import json
import socket
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

from cdc_pipeline.alerts import emit_alert
from cdc_pipeline.logging_setup import configure_logging


def lines(capsys: pytest.CaptureFixture[str]) -> list[dict[str, Any]]:
    return [json.loads(line) for line in capsys.readouterr().err.splitlines()]


def test_alert_is_logged(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging()
    emit_alert("G9_DELETE_RATIO", "too many", severity="CRITICAL", context={"batch_id": "b1"})
    [entry] = lines(capsys)
    assert entry["alert"] is True
    assert (entry["code"], entry["severity"], entry["level"]) == (
        "G9_DELETE_RATIO",
        "CRITICAL",
        "CRITICAL",
    )
    assert (entry["msg"], entry["context"]) == ("too many", {"batch_id": "b1"})


class _Hook(BaseHTTPRequestHandler):
    received: list[tuple[str, str, Any]] = []
    status = 200

    def do_POST(self) -> None:
        body = self.rfile.read(int(self.headers["Content-Length"]))
        self.received.append((self.path, self.headers["Content-Type"], json.loads(body)))
        self.send_response(self.status)
        self.end_headers()

    def log_message(self, format: str, *args: Any) -> None:
        pass


@pytest.fixture
def hook(monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    _Hook.received, _Hook.status = [], 200
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Hook)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}/hook/secret-token"
    server.shutdown()
    server.server_close()


def test_webhook_receives_json(hook: str) -> None:
    emit_alert("CODE", "something broke", severity="WARNING", webhook_url=hook)
    assert _Hook.received == [
        ("/hook/secret-token", "application/json", {"text": "[WARNING] CODE: something broke"})
    ]


def closed_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@pytest.mark.parametrize("kind", ["unreachable", "server error", "not a url"])
def test_a_failing_webhook_is_swallowed(
    hook: str, kind: str, capsys: pytest.CaptureFixture[str]
) -> None:
    configure_logging()
    url = hook
    if kind == "unreachable":
        url = f"http://127.0.0.1:{closed_port()}/secret-token"
    elif kind == "server error":
        _Hook.status = 500
    else:
        url = "secret-token"
    emit_alert("CODE", "something broke", severity="CRITICAL", webhook_url=url)
    first, second = lines(capsys)
    assert first["alert"] is True
    assert (second["msg"], second["level"]) == ("alert webhook failed", "WARNING")
    assert "secret-token" not in json.dumps([first, second])
