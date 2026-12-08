"""Keeps .env.example in step with config.py."""

from __future__ import annotations

import re
from dataclasses import replace
from pathlib import Path

from cdc_pipeline.config import Settings, load_settings

ENV_EXAMPLE = Path(__file__).resolve().parents[2] / ".env.example"
# Listed in .env.example but not read by Settings.
NOT_IN_SETTINGS = {"GOOGLE_APPLICATION_CREDENTIALS", "POSTGRES_PASSWORD", "AIRFLOW_DB_PASSWORD"}
SECRETS = ("SOURCE_DB_PASSWORD", "DEBEZIUM_DB_PASSWORD", "POSTGRES_PASSWORD", "AIRFLOW_DB_PASSWORD")


def _entries() -> dict[str, str]:
    lines = ENV_EXAMPLE.read_text().splitlines()
    return dict(line.split("=", 1) for line in lines if line.strip() and not line.startswith("#"))


def test_lists_every_variable() -> None:
    names = set(re.findall(r"^(?:# )?([A-Z][A-Z0-9_]+)=", ENV_EXAMPLE.read_text(), re.MULTILINE))
    expected = {name.upper() for name in Settings.__dataclass_fields__} | NOT_IN_SETTINGS
    assert names == expected


def test_values_equal_defaults_and_secrets_are_placeholders() -> None:
    entries = _entries()
    assert all(entries[name] == "change-me" for name in SECRETS)
    from_file = load_settings(entries)
    assert replace(from_file, source_db_password=None, debezium_db_password=None) == (
        load_settings({})
    )
