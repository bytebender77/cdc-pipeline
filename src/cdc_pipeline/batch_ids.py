"""Batch identifiers: `b_<UTC start time>_<6 hex>` (docs/INTERFACES.md §3.2).

Lexical order equals start-time order, and the characters are safe inside table names.
"""

from __future__ import annotations

import random
import re
import secrets
from datetime import UTC, datetime

BATCH_ID_PATTERN: re.Pattern[str] = re.compile(r"^b_\d{8}T\d{6}_[0-9a-f]{6}$")


def new_batch_id(now: datetime, rng: random.Random | None = None) -> str:
    if now.tzinfo is None:
        raise ValueError("new_batch_id needs a timezone-aware datetime")
    suffix = secrets.token_hex(3) if rng is None else f"{rng.getrandbits(24):06x}"
    return f"b_{now.astimezone(UTC):%Y%m%dT%H%M%S}_{suffix}"


def validate_batch_id(value: str) -> str:
    # fullmatch: `$` alone would accept a trailing newline. isascii: `\d` also matches
    # non-ASCII digits, and the id is embedded in table names.
    if not value.isascii() or BATCH_ID_PATTERN.fullmatch(value) is None:
        raise ValueError(f"invalid batch_id: {value!r}")
    return value
