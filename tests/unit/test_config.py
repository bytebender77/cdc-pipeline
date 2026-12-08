from __future__ import annotations

from pathlib import Path

import pytest

from cdc_pipeline.config import Settings, load_settings
from cdc_pipeline.errors import ConfigError


def test_defaults_match_interfaces() -> None:
    s = load_settings({})
    expected = {
        "cdc_env": "local",
        "warehouse_backend": "duckdb",
        "duckdb_path": Path("data/warehouse.duckdb"),
        "bq_project": None,
        "bq_dataset": "cdc",
        "bq_location": "US",
        "kafka_bootstrap_servers": "localhost:9094",
        "kafka_consumer_group": "cdc-warehouse-loader",
        "kafka_topic_prefix": "cdc",
        "max_events_per_partition": 5000,
        "extract_timeout_seconds": 60.0,
        "contracts_dir": Path("contracts"),
        "source_db_host": "localhost",
        "source_db_port": 5433,
        "source_db_name": "shop",
        "source_db_user": "app",
        "source_db_password": None,
        "debezium_db_user": "debezium",
        "debezium_db_password": None,
        "connect_url": "http://localhost:8083",
        "connector_name": "cdc-postgres",
        "replication_slot_name": "cdc_slot",
        "source_lag_alert_minutes": 15,
        "freshness_alert_minutes": 20,
        "consumer_lag_alert_events": 10000,
        "unresolved_key_grace_minutes": 60,
        "slot_lag_alert_bytes": 1073741824,
        "quarantine_rate_alert_24h": 0.02,
        "volume_spike_factor": 10.0,
        "volume_min_history": 5,
        "staging_retention_days": 7,
        "alert_webhook_url": None,
        "log_level": "INFO",
    }
    assert {name: getattr(s, name) for name in expected} == expected
    assert set(expected) == set(Settings.__dataclass_fields__)


def test_overrides_are_parsed_to_types() -> None:
    s = load_settings(
        {
            "MAX_EVENTS_PER_PARTITION": "10",
            "EXTRACT_TIMEOUT_SECONDS": "2.5",
            "DUCKDB_PATH": "/tmp/x.duckdb",
            "QUARANTINE_RATE_ALERT_24H": "0.5",
            "KAFKA_TOPIC_PREFIX": "shop",
        }
    )
    assert s.max_events_per_partition == 10
    assert s.extract_timeout_seconds == 2.5
    assert s.duckdb_path == Path("/tmp/x.duckdb")
    assert s.quarantine_rate_alert_24h == 0.5
    assert s.topic_for("customers") == "shop.public.customers"


def test_empty_value_means_default() -> None:
    s = load_settings({"BQ_PROJECT": "", "ALERT_WEBHOOK_URL": "", "BQ_DATASET": ""})
    assert s.bq_project is None
    assert s.alert_webhook_url is None
    assert s.bq_dataset == "cdc"


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("MAX_EVENTS_PER_PARTITION", "lots"),
        ("MAX_EVENTS_PER_PARTITION", "0"),
        ("SOURCE_DB_PORT", "70000"),
        ("EXTRACT_TIMEOUT_SECONDS", "nan"),
        ("QUARANTINE_RATE_ALERT_24H", "1.5"),
        ("WAREHOUSE_BACKEND", "snowflake"),
        ("CDC_ENV", "staging"),
        ("LOG_LEVEL", "LOUD"),
    ],
)
def test_bad_value_raises_config_error(name: str, value: str) -> None:
    with pytest.raises(ConfigError, match=name):
        load_settings({name: value})


def test_bigquery_requires_project() -> None:
    with pytest.raises(ConfigError, match="BQ_PROJECT"):
        load_settings({"WAREHOUSE_BACKEND": "bigquery"})
    assert load_settings({"WAREHOUSE_BACKEND": "bigquery", "BQ_PROJECT": "p"}).bq_project == "p"


def test_masked_hides_secrets(settings: Settings) -> None:
    masked = settings.masked()
    assert masked["source_db_password"] == "***"
    assert masked["debezium_db_password"] == "***"
    assert "test-source-pw" not in str(masked) + repr(settings)
    assert "test-dbz-pw" not in str(masked) + repr(settings)


def test_masked_hides_webhook_url() -> None:
    s = load_settings({"ALERT_WEBHOOK_URL": "https://hooks.example.test/T000/secret"})
    assert s.masked()["alert_webhook_url"] == "***"


def test_topics(settings: Settings) -> None:
    assert settings.topic_for("orders") == "cdc.public.orders"
    assert settings.topics == (
        "cdc.public.customers",
        "cdc.public.products",
        "cdc.public.orders",
    )


def test_source_dsn_escapes_password() -> None:
    s = load_settings({"SOURCE_DB_PASSWORD": "p@ss/word"})
    assert s.source_dsn() == "postgresql://app:p%40ss%2Fword@localhost:5433/shop"


def test_source_dsn_without_password_raises() -> None:
    with pytest.raises(ConfigError, match="SOURCE_DB_PASSWORD"):
        load_settings({}).source_dsn()
