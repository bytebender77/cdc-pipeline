"""SQL shared by both warehouses (docs/INTERFACES.md §4.16).

A template names tables as `{table_name}` and parameters as `@name`. It must never contain `@` or
braces inside a string literal. Later phases add their templates here.
"""

from __future__ import annotations

import re
from collections.abc import Callable

from cdc_pipeline.warehouse.schema import TABLES

_PARAM = re.compile(r"@([A-Za-z_]\w*)")


def render(template: str, qualify: Callable[[str], str]) -> str:
    """Replace every `{table}`; any other placeholder raises KeyError."""
    return template.format_map({name: qualify(name) for name in TABLES})


def param_names(sql: str) -> set[str]:
    return set(_PARAM.findall(sql))


def select_batch_rows(table: str) -> str:
    """For the raw, staging and quarantine tables: one batch in Kafka order."""
    return (
        f"SELECT * FROM {{{table}}} WHERE batch_id = @batch_id "
        "ORDER BY kafka_topic, kafka_partition, kafka_offset"
    )
