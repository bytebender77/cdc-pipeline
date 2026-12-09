"""Row hashes and surrogate keys (docs/INTERFACES.md §4.12).

Both are deterministic, so a replay or a rebuild produces identical rows.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from datetime import datetime
from decimal import Decimal
from typing import Any

from cdc_pipeline.timeutil import isoformat_z
from cdc_pipeline.types import Entity


def canonical_value(value: Any) -> Any:
    """A JSON-safe form in which equal values look equal: 20 and 20.00, or one instant."""
    if value is None or isinstance(value, bool | int | str):
        return value
    if isinstance(value, Decimal):
        return f"{value:.2f}"
    if isinstance(value, datetime):
        return isoformat_z(value)
    raise TypeError(f"cannot hash a {type(value).__name__}")


def row_hash(record: Mapping[str, Any], columns: Sequence[str]) -> str:
    """Hash of the listed columns only, in the listed order."""
    values = [canonical_value(record[column]) for column in columns]
    return hashlib.sha256(json.dumps(values, separators=(",", ":")).encode()).hexdigest()


def surrogate_key(entity: Entity, natural_key: int, source_lsn: int) -> int:
    """A positive 63-bit key for the version of a row that one source change created."""
    digest = hashlib.sha256(f"{entity}|{natural_key}|{source_lsn}".encode()).digest()
    return int.from_bytes(digest[:8], "big") >> 1
