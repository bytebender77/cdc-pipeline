"""Each bad value must break the contract rule it is named after (contracts: DESIGN §7)."""

from __future__ import annotations

import random
import re
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, get_args

import pytest

from cdc_pipeline.generator.bad_data import BAD_KINDS_BY_ENTITY, BadKind, make_bad_values
from cdc_pipeline.types import Entity

NOW = datetime(2026, 12, 9, 10, 0, 0, tzinfo=UTC)
EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")

# kind -> (column it overrides, exact value from the plan, "breaks the rule" predicate)
EXPECTED: dict[str, tuple[str, Any, Callable[[Any], bool]]] = {
    "invalid_email": ("email", "not-an-email", lambda v: EMAIL.match(v) is None),
    "bad_tier": ("tier", "platinum", lambda v: v not in {"bronze", "silver", "gold"}),
    "null_name": ("name", None, lambda v: v is None),
    "future_updated_at": (
        "updated_at",
        NOW + timedelta(days=1),
        lambda v: v > NOW + timedelta(seconds=300),
    ),
    "negative_price": ("price", Decimal("-5.00"), lambda v: v < Decimal("0.01")),
    "bad_category": (
        "category",
        "weapons",
        lambda v: v not in {"electronics", "books", "home", "toys", "grocery"},
    ),
    "zero_quantity": ("quantity", 0, lambda v: v < 1),
    "bad_status": ("status", "lost", lambda v: v not in {"placed", "paid", "shipped", "cancelled"}),
}

CASES = [(entity, kind) for entity, kinds in BAD_KINDS_BY_ENTITY.items() for kind in kinds]


def test_kinds_by_entity_match_interfaces() -> None:
    assert BAD_KINDS_BY_ENTITY == {
        "customers": ("invalid_email", "bad_tier", "null_name", "future_updated_at"),
        "products": ("negative_price", "bad_category", "null_name"),
        "orders": ("zero_quantity", "bad_status"),
    }
    assert {kind for _, kind in CASES} == set(get_args(BadKind)) == set(EXPECTED)


@pytest.mark.parametrize(("entity", "kind"), CASES)
def test_every_kind_breaks_its_rule(entity: Entity, kind: BadKind) -> None:
    column, value, breaks_rule = EXPECTED[kind]
    values = make_bad_values(entity, kind, random.Random(1), NOW)
    assert values == {column: value}
    assert breaks_rule(values[column])


@pytest.mark.parametrize(
    ("entity", "kind"),
    [("customers", "no_such_kind"), ("orders", "invalid_email"), ("nothing", "bad_status")],
)
def test_unknown_kind_raises(entity: Any, kind: Any) -> None:
    with pytest.raises(ValueError, match="unknown bad kind"):
        make_bad_values(entity, kind, random.Random(1), NOW)
