"""Connector config rendering and the REST client, against a stub server on localhost."""

from __future__ import annotations

import json
import socket
import threading
import urllib.error
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from cdc_pipeline.cli import main
from cdc_pipeline.connector import (
    ConnectClient,
    is_running,
    register_connector,
    render_connector_config,
)
from cdc_pipeline.errors import ConfigError, ConnectorError

ROOT = Path(__file__).resolve().parents[2]
TEMPLATE = ROOT / "debezium" / "postgres-connector.json"
ENV = {"DEBEZIUM_DB_USER": "debezium", "DEBEZIUM_DB_PASSWORD": "dbz-test-pw"}


def status_of(connector: str, *tasks: str) -> dict[str, Any]:
    return {
        "name": "cdc-postgres",
        "connector": {"state": connector},
        "tasks": [{"id": i, "state": state} for i, state in enumerate(tasks)],
    }


RUNNING = status_of("RUNNING", "RUNNING")


class Stub:
    """Records requests; answers each with the next scripted (status, body)."""

    def __init__(self) -> None:
        self.requests: list[tuple[str, str, Any]] = []
        self.replies: list[tuple[int, Any]] = []
        self.url = ""


@pytest.fixture
def stub() -> Iterator[Stub]:
    state = Stub()

    class Handler(BaseHTTPRequestHandler):
        def _handle(self) -> None:
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length)
            state.requests.append((self.command, self.path, json.loads(raw) if raw else None))
            code, body = state.replies.pop(0) if state.replies else (200, {})
            payload = b"" if body is None else json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        do_GET = do_PUT = do_POST = _handle

        def log_message(self, format: str, *args: Any) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    state.url = f"http://127.0.0.1:{server.server_port}"
    yield state
    server.shutdown()
    server.server_close()


def closed_port_url() -> str:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return f"http://127.0.0.1:{probe.getsockname()[1]}"


def test_render_substitutes_credentials() -> None:
    config = render_connector_config(TEMPLATE, ENV)
    assert config["database.user"] == "debezium"
    assert config["database.password"] == "dbz-test-pw"
    assert "${" not in json.dumps(config)
    assert "dbz-test-pw" not in TEMPLATE.read_text()


def test_rendered_config_matches_the_design() -> None:
    config = render_connector_config(TEMPLATE, ENV)
    assert config["plugin.name"] == "pgoutput"
    assert config["snapshot.mode"] == "initial"
    assert config["slot.name"] == "cdc_slot"
    assert config["publication.name"] == "cdc_publication"
    assert config["publication.autocreate.mode"] == "disabled"
    assert config["table.include.list"] == "public.customers,public.products,public.orders"
    assert config["decimal.handling.mode"] == "string"
    assert config["tombstones.on.delete"] == "false"
    assert config["heartbeat.interval.ms"] == "10000"
    assert config["topic.prefix"] == "cdc"
    assert config["value.converter.schemas.enable"] == "false"
    assert config["key.converter.schemas.enable"] == "false"
    assert config["topic.creation.default.partitions"] == "3"
    assert config["topic.creation.default.retention.ms"] == "-1"
    assert len(config) == 25  # the DESIGN §4.1 keys and nothing else


@pytest.mark.parametrize("env", [{}, {"DEBEZIUM_DB_USER": "debezium", "DEBEZIUM_DB_PASSWORD": ""}])
def test_missing_variable_raises_config_error(env: dict[str, str]) -> None:
    with pytest.raises(ConfigError, match="DEBEZIUM_DB_"):
        render_connector_config(TEMPLATE, env)


def test_unrenderable_password_is_not_echoed() -> None:
    with pytest.raises(ConfigError) as error:
        render_connector_config(TEMPLATE, {**ENV, "DEBEZIUM_DB_PASSWORD": 'se"cretpw'})
    assert "cretpw" not in str(error.value)


def test_missing_template_raises_config_error(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="cannot read"):
        render_connector_config(tmp_path / "nope.json", ENV)


def test_put_sends_the_config(stub: Stub) -> None:
    config = render_connector_config(TEMPLATE, ENV)
    stub.replies = [(201, {"name": "cdc-postgres"})]
    assert ConnectClient(stub.url).put_connector_config("cdc-postgres", config) == {
        "name": "cdc-postgres"
    }
    assert stub.requests == [("PUT", "/connectors/cdc-postgres/config", config)]


def test_status_and_restart_paths(stub: Stub) -> None:
    stub.replies = [(200, RUNNING), (204, None), (204, None)]
    client = ConnectClient(stub.url + "/")
    assert client.connector_status("cdc-postgres") == RUNNING
    client.restart_connector("cdc-postgres")
    client.restart_connector("cdc-postgres", include_tasks=False)
    assert [(method, path) for method, path, _ in stub.requests] == [
        ("GET", "/connectors/cdc-postgres/status"),
        ("POST", "/connectors/cdc-postgres/restart?includeTasks=true"),
        ("POST", "/connectors/cdc-postgres/restart?includeTasks=false"),
    ]


def test_http_error_reports_status_and_body(stub: Stub) -> None:
    stub.replies = [(500, {"message": "boom in connect"})]
    with pytest.raises(ConnectorError, match="HTTP 500.*boom in connect"):
        ConnectClient(stub.url).connector_status("cdc-postgres")


def test_connection_refused_raises_connector_error() -> None:
    with pytest.raises(ConnectorError, match="failed"):
        ConnectClient(closed_port_url()).connector_status("cdc-postgres")


class FlakyClient(ConnectClient):
    """Each call takes the next outcome: an exception cause to raise, or a value to return."""

    def __init__(self, puts: list[Any], statuses: list[Any]) -> None:
        super().__init__("http://unused")
        self.puts, self.statuses = puts, statuses

    @staticmethod
    def _next(outcomes: list[Any]) -> Any:
        outcome = outcomes.pop(0) if len(outcomes) > 1 else outcomes[0]
        if isinstance(outcome, Exception):
            raise ConnectorError(str(outcome)) from outcome
        return outcome

    def put_connector_config(self, name: str, config: Any) -> dict[str, Any]:
        return self._next(self.puts)

    def connector_status(self, name: str) -> dict[str, Any]:
        return self._next(self.statuses)


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def sleep(self, seconds: float) -> None:
        self.now += seconds


def http_error(code: int) -> urllib.error.HTTPError:
    return urllib.error.HTTPError("http://unused", code, "error", {}, None)  # type: ignore[arg-type]


def register(client: ConnectClient, clock: Clock) -> dict[str, Any]:
    return register_connector(
        client, "cdc-postgres", {}, sleep_fn=clock.sleep, monotonic_fn=lambda: clock.now
    )


def test_register_retries_until_connect_answers_and_the_task_runs() -> None:
    client = FlakyClient(
        puts=[ConnectionRefusedError(), ConnectionResetError(), http_error(409), {}],
        statuses=[http_error(404), status_of("RUNNING"), RUNNING],
    )
    clock = Clock()
    assert register(client, clock) == RUNNING
    assert 0 < clock.now < 60


def test_register_gives_up_after_60_seconds() -> None:
    clock = Clock()
    with pytest.raises(ConnectorError):
        register(FlakyClient(puts=[ConnectionRefusedError()], statuses=[RUNNING]), clock)
    assert clock.now == 60


def test_register_does_not_retry_a_rejected_config() -> None:
    clock = Clock()
    with pytest.raises(ConnectorError):
        register(FlakyClient(puts=[http_error(400)], statuses=[RUNNING]), clock)
    assert clock.now == 0


def test_register_returns_a_failed_status_at_once() -> None:
    clock = Clock()
    failed = status_of("RUNNING", "FAILED")
    assert register(FlakyClient(puts=[{}], statuses=[failed]), clock) == failed
    assert clock.now == 0
    assert not is_running(failed)
    assert not is_running(status_of("RUNNING"))  # no task yet
    assert is_running(RUNNING)


def set_cli_env(monkeypatch: pytest.MonkeyPatch, url: str) -> None:
    monkeypatch.chdir(ROOT)
    monkeypatch.setenv("CONNECT_URL", url)
    monkeypatch.setenv("CONNECTOR_NAME", "cdc-postgres")
    for name, value in ENV.items():
        monkeypatch.setenv(name, value)


@pytest.mark.parametrize(("status", "code"), [(RUNNING, 0), (status_of("RUNNING", "FAILED"), 1)])
def test_cli_register_prints_status_only(
    stub: Stub,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    status: dict[str, Any],
    code: int,
) -> None:
    set_cli_env(monkeypatch, stub.url)
    # the PUT reply echoes the password, so it must never reach the terminal
    stub.replies = [(201, {"config": {"database.password": "dbz-test-pw"}}), (200, status)]
    assert main(["connector", "register"]) == code
    output = capsys.readouterr()
    assert json.loads(output.out) == status
    assert "dbz-test-pw" not in output.out + output.err


def test_cli_status_and_restart(
    stub: Stub, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    set_cli_env(monkeypatch, stub.url)
    stub.replies = [(200, RUNNING), (204, None)]
    assert main(["connector", "status"]) == 0
    assert json.loads(capsys.readouterr().out) == RUNNING
    assert main(["connector", "restart"]) == 0
    assert capsys.readouterr().out == ""
