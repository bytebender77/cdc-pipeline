"""Kafka Connect REST client and the connector configuration (docs/DESIGN.md §4.1)."""

from __future__ import annotations

import http.client
import json
import string
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from cdc_pipeline.errors import ConfigError, ConnectorError

_MAX_ERROR_BODY = 2000
_REBALANCING = 409  # Connect answers this while its workers are still joining the group


class ConnectClient:
    def __init__(self, base_url: str, timeout_s: float = 10.0) -> None:
        self._base_url = base_url.rstrip("/")
        self._timeout_s = timeout_s

    def put_connector_config(self, name: str, config: Mapping[str, str]) -> dict[str, Any]:
        """Create the connector, or update it if it exists. The reply includes the password."""
        return self._json("PUT", f"{_connector_path(name)}/config", dict(config))

    def connector_status(self, name: str) -> dict[str, Any]:
        return self._json("GET", f"{_connector_path(name)}/status")

    def restart_connector(self, name: str, include_tasks: bool = True) -> None:
        flag = "true" if include_tasks else "false"
        self._request("POST", f"{_connector_path(name)}/restart?includeTasks={flag}")

    def _json(
        self, method: str, path: str, body: Mapping[str, str] | None = None
    ) -> dict[str, Any]:
        reply = self._request(method, path, body)
        try:
            parsed = json.loads(reply)
        except ValueError as exc:
            raise ConnectorError(f"{method} {path}: reply is not JSON") from exc
        if not isinstance(parsed, dict):
            raise ConnectorError(f"{method} {path}: reply is not a JSON object")
        return parsed

    def _request(self, method: str, path: str, body: Mapping[str, str] | None = None) -> bytes:
        url = self._base_url + path
        data = None if body is None else json.dumps(body).encode()
        headers = {"Accept": "application/json", "Content-Type": "application/json"}
        try:
            request = urllib.request.Request(url, data=data, method=method, headers=headers)
            with urllib.request.urlopen(request, timeout=self._timeout_s) as response:
                reply: bytes = response.read()
                return reply
        except urllib.error.HTTPError as exc:
            text = exc.read().decode(errors="replace")[:_MAX_ERROR_BODY]
            raise ConnectorError(f"{method} {url} returned HTTP {exc.code}: {text}") from exc
        except (OSError, http.client.HTTPException, ValueError) as exc:  # URLError is an OSError
            raise ConnectorError(f"{method} {url} failed: {exc}") from exc


def _connector_path(name: str) -> str:
    return f"/connectors/{urllib.parse.quote(name, safe='')}"


def render_connector_config(template_path: Path, env: Mapping[str, str]) -> dict[str, str]:
    """Fill `${VAR}` placeholders from `env`. An empty value counts as missing (D-021)."""
    try:
        text = template_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ConfigError(f"cannot read connector template {template_path}: {exc}") from exc
    set_values = {name: value for name, value in env.items() if value}
    try:
        config = json.loads(string.Template(text).substitute(set_values))
    except KeyError as exc:
        raise ConfigError(f"environment variable {exc.args[0]} is not set") from None
    except ValueError as exc:  # never echo the rendered text: it holds the password
        raise ConfigError(f"{template_path} did not render to valid JSON: {exc}") from None
    if not isinstance(config, dict) or not all(isinstance(v, str) for v in config.values()):
        raise ConfigError(f"{template_path} must hold one object with string values")
    return config


def _call_until_ready(
    call: Callable[[], dict[str, Any]],
    deadline: float,
    sleep_fn: Callable[[float], None],
    monotonic_fn: Callable[[], float],
) -> dict[str, Any]:
    """Retry while Connect is not answering yet (it starts slowly); fail on a real HTTP error."""
    while True:
        try:
            return call()
        except ConnectorError as exc:
            cause = exc.__cause__
            answered = isinstance(cause, urllib.error.HTTPError) and cause.code != _REBALANCING
            if answered or monotonic_fn() >= deadline:
                raise
        sleep_fn(2.0)


def register_connector(
    client: ConnectClient,
    name: str,
    config: Mapping[str, str],
    timeout_s: float = 60.0,
    sleep_fn: Callable[[float], None] = time.sleep,
    monotonic_fn: Callable[[], float] = time.monotonic,
) -> dict[str, Any]:
    """PUT the config, then wait until the connector and its task settle. Returns the status."""
    deadline = monotonic_fn() + timeout_s
    _call_until_ready(
        lambda: client.put_connector_config(name, config), deadline, sleep_fn, monotonic_fn
    )
    while True:
        try:
            status = client.connector_status(name)
        except ConnectorError:  # the status can lag a moment behind the PUT
            if monotonic_fn() >= deadline:
                raise
        else:
            if is_settled(status) or monotonic_fn() >= deadline:
                return status
        sleep_fn(1.0)


def _states(status: Mapping[str, Any]) -> list[str]:
    tasks = [str(task.get("state")) for task in status.get("tasks", [])]
    return [str(status.get("connector", {}).get("state")), *tasks]


def is_running(status: Mapping[str, Any]) -> bool:
    """The connector and at least one task are RUNNING, and no task is anything else."""
    states = _states(status)
    return len(states) > 1 and all(state == "RUNNING" for state in states)


def is_settled(status: Mapping[str, Any]) -> bool:
    return is_running(status) or "FAILED" in _states(status)
