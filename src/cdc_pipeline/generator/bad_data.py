"""Values that break one data contract rule each (docs/BUILD_PLAN.md Phase 2)."""

from __future__ import annotations

import random
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any, Literal

from cdc_pipeline.types import Entity

BadKind = Literal[
    "invalid_email",
    "bad_tier",
    "null_name",
    "negative_price",
    "bad_category",
    "zero_quantity",
    "bad_status",
    "future_updated_at",
]

BAD_KINDS_BY_ENTITY: dict[Entity, tuple[BadKind, ...]] = {
    "customers": ("invalid_email", "bad_tier", "null_name", "future_updated_at"),
    "products": ("negative_price", "bad_category", "null_name"),
    "orders": ("zero_quantity", "bad_status"),
}


def make_bad_values(
    entity: Entity, kind: BadKind, rng: random.Random, now: datetime
) -> dict[str, Any]:
    """Return the columns to override on an otherwise valid row of `entity`.

    `rng` is part of the interface; today every kind has one fixed bad value.
    """
    if kind not in BAD_KINDS_BY_ENTITY.get(entity, ()):
        raise ValueError(f"unknown bad kind for {entity}: {kind!r}")
    values: dict[BadKind, dict[str, Any]] = {
        "invalid_email": {"email": "not-an-email"},
        "bad_tier": {"tier": "platinum"},
        "null_name": {"name": None},
        "future_updated_at": {"updated_at": now + timedelta(days=1)},
        "negative_price": {"price": Decimal("-5.00")},
        "bad_category": {"category": "weapons"},
        "zero_quantity": {"quantity": 0},
        "bad_status": {"status": "lost"},
    }
    return values[kind]
