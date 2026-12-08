"""Settings read from environment variables (docs/INTERFACES.md §4.1 and §5).

An unset variable and an empty one both mean "use the default".
"""

from __future__ import annotations

import math
import os
from collections.abc import Mapping
from dataclasses import dataclass, field, fields
from pathlib import Path
from typing import Any, Literal, cast
from urllib.parse import quote

from cdc_pipeline.errors import ConfigError
from cdc_pipeline.types import ENTITIES, Entity

_SECRET_FIELDS = ("source_db_password", "debezium_db_password", "alert_webhook_url")
_LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")


@dataclass(frozen=True)
class Settings:
    cdc_env: Literal["local", "prod"]
    warehouse_backend: Literal["duckdb", "bigquery"]
    duckdb_path: Path
    bq_project: str | None
    bq_dataset: str
    bq_location: str
    kafka_bootstrap_servers: str
    kafka_consumer_group: str
    kafka_topic_prefix: str
    max_events_per_partition: int
    extract_timeout_seconds: float
    contracts_dir: Path
    source_db_host: str
    source_db_port: int
    source_db_name: str
    source_db_user: str
    source_db_password: str | None = field(repr=False)
    debezium_db_user: str
    debezium_db_password: str | None = field(repr=False)
    connect_url: str
    connector_name: str
    replication_slot_name: str
    source_lag_alert_minutes: int
    freshness_alert_minutes: int
    consumer_lag_alert_events: int
    unresolved_key_grace_minutes: int
    slot_lag_alert_bytes: int
    quarantine_rate_alert_24h: float
    volume_spike_factor: float
    volume_min_history: int
    staging_retention_days: int
    alert_webhook_url: str | None
    log_level: str

    def topic_for(self, entity: Entity) -> str:
        return f"{self.kafka_topic_prefix}.public.{entity}"

    @property
    def topics(self) -> tuple[str, ...]:
        return tuple(self.topic_for(entity) for entity in ENTITIES)

    def source_dsn(self) -> str:
        if self.source_db_password is None:
            raise ConfigError("SOURCE_DB_PASSWORD is not set")
        user = quote(self.source_db_user, safe="")
        password = quote(self.source_db_password, safe="")
        name = quote(self.source_db_name, safe="")
        return f"postgresql://{user}:{password}@{self.source_db_host}:{self.source_db_port}/{name}"

    def masked(self) -> dict[str, Any]:
        """JSON-safe view with secrets replaced, for `cdc config show`."""
        out: dict[str, Any] = {}
        for f in fields(self):
            value = getattr(self, f.name)
            if f.name in _SECRET_FIELDS and value is not None:
                value = "***"
            out[f.name] = str(value) if isinstance(value, Path) else value
        return out


class _Env:
    def __init__(self, env: Mapping[str, str]) -> None:
        self._env = env

    def optional(self, name: str) -> str | None:
        return self._env.get(name) or None

    def text(self, name: str, default: str) -> str:
        return self.optional(name) or default

    def choice(self, name: str, default: str, allowed: tuple[str, ...]) -> str:
        value = self.text(name, default)
        if value not in allowed:
            raise ConfigError(f"{name} must be one of {allowed}, got {value!r}")
        return value

    def integer(self, name: str, default: int, minimum: int = 0, maximum: float = math.inf) -> int:
        raw = self.text(name, str(default))
        try:
            value = int(raw)
        except ValueError as exc:
            raise ConfigError(f"{name} must be an integer, got {raw!r}") from exc
        if not minimum <= value <= maximum:
            raise ConfigError(f"{name} is out of range: {value}")
        return value

    def number(
        self, name: str, default: float, minimum: float = 0.0, maximum: float = math.inf
    ) -> float:
        raw = self.text(name, str(default))
        try:
            value = float(raw)
        except ValueError as exc:
            raise ConfigError(f"{name} must be a number, got {raw!r}") from exc
        if not math.isfinite(value) or not minimum <= value <= maximum:
            raise ConfigError(f"{name} is out of range: {raw!r}")
        return value


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    e = _Env(os.environ if env is None else env)
    settings = Settings(
        cdc_env=cast('Literal["local", "prod"]', e.choice("CDC_ENV", "local", ("local", "prod"))),
        warehouse_backend=cast(
            'Literal["duckdb", "bigquery"]',
            e.choice("WAREHOUSE_BACKEND", "duckdb", ("duckdb", "bigquery")),
        ),
        duckdb_path=Path(e.text("DUCKDB_PATH", "data/warehouse.duckdb")),
        bq_project=e.optional("BQ_PROJECT"),
        bq_dataset=e.text("BQ_DATASET", "cdc"),
        bq_location=e.text("BQ_LOCATION", "US"),
        kafka_bootstrap_servers=e.text("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"),
        kafka_consumer_group=e.text("KAFKA_CONSUMER_GROUP", "cdc-warehouse-loader"),
        kafka_topic_prefix=e.text("KAFKA_TOPIC_PREFIX", "cdc"),
        max_events_per_partition=e.integer("MAX_EVENTS_PER_PARTITION", 5000, minimum=1),
        extract_timeout_seconds=e.number("EXTRACT_TIMEOUT_SECONDS", 60.0, minimum=1.0),
        contracts_dir=Path(e.text("CONTRACTS_DIR", "contracts")),
        source_db_host=e.text("SOURCE_DB_HOST", "localhost"),
        source_db_port=e.integer("SOURCE_DB_PORT", 5433, minimum=1, maximum=65535),
        source_db_name=e.text("SOURCE_DB_NAME", "shop"),
        source_db_user=e.text("SOURCE_DB_USER", "app"),
        source_db_password=e.optional("SOURCE_DB_PASSWORD"),
        debezium_db_user=e.text("DEBEZIUM_DB_USER", "debezium"),
        debezium_db_password=e.optional("DEBEZIUM_DB_PASSWORD"),
        connect_url=e.text("CONNECT_URL", "http://localhost:8083"),
        connector_name=e.text("CONNECTOR_NAME", "cdc-postgres"),
        replication_slot_name=e.text("REPLICATION_SLOT_NAME", "cdc_slot"),
        source_lag_alert_minutes=e.integer("SOURCE_LAG_ALERT_MINUTES", 15),
        freshness_alert_minutes=e.integer("FRESHNESS_ALERT_MINUTES", 20),
        consumer_lag_alert_events=e.integer("CONSUMER_LAG_ALERT_EVENTS", 10000),
        unresolved_key_grace_minutes=e.integer("UNRESOLVED_KEY_GRACE_MINUTES", 60),
        slot_lag_alert_bytes=e.integer("SLOT_LAG_ALERT_BYTES", 1073741824),
        quarantine_rate_alert_24h=e.number("QUARANTINE_RATE_ALERT_24H", 0.02, maximum=1.0),
        volume_spike_factor=e.number("VOLUME_SPIKE_FACTOR", 10.0),
        volume_min_history=e.integer("VOLUME_MIN_HISTORY", 5, minimum=1),
        staging_retention_days=e.integer("STAGING_RETENTION_DAYS", 7),
        alert_webhook_url=e.optional("ALERT_WEBHOOK_URL"),
        log_level=e.choice("LOG_LEVEL", "INFO", _LOG_LEVELS),
    )
    if settings.warehouse_backend == "bigquery" and settings.bq_project is None:
        raise ConfigError("BQ_PROJECT is required when WAREHOUSE_BACKEND=bigquery")
    return settings
