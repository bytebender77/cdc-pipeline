from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from cdc_pipeline.transform.hashing import canonical_value, row_hash, surrogate_key

NOW = datetime(2026, 12, 9, 10, 15, tzinfo=UTC)
RECORD = {"name": "Asha", "city": None, "tier": "gold", "price": Decimal("20.00")}


def test_canonical_value() -> None:
    assert canonical_value(None) is None
    assert canonical_value(True) is True
    assert canonical_value(7) == 7
    assert canonical_value("x") == "x"
    assert canonical_value(Decimal("20")) == "20.00"
    assert canonical_value(NOW) == "2026-12-09T10:15:00.000000Z"
    with pytest.raises(TypeError):
        canonical_value(1.5)
    with pytest.raises(ValueError):
        canonical_value(datetime(2026, 1, 1))  # a naive time is ambiguous


def test_row_hash_is_the_documented_sha256() -> None:
    expected = hashlib.sha256(b'["Asha",null,"20.00"]').hexdigest()
    assert row_hash(RECORD, ["name", "city", "price"]) == expected
    assert len(expected) == 64


def test_row_hash_ignores_unlisted_columns() -> None:
    columns = ["name", "tier"]
    base = row_hash(RECORD, columns)
    assert row_hash({**RECORD, "city": "Pune", "extra": 1}, columns) == base
    assert row_hash({**RECORD, "tier": "silver"}, columns) != base
    assert row_hash({**RECORD, "name": "Asha "}, columns) != base


def test_row_hash_depends_on_column_order() -> None:
    assert row_hash(RECORD, ["name", "tier"]) != row_hash(RECORD, ["tier", "name"])


def test_row_hash_separates_values() -> None:
    assert row_hash({"a": "x,y", "b": ""}, ["a", "b"]) != row_hash(
        {"a": "x", "b": "y,"}, ["a", "b"]
    )
    assert row_hash({"a": None}, ["a"]) != row_hash({"a": "null"}, ["a"])
    assert row_hash({"a": True}, ["a"]) != row_hash({"a": 1}, ["a"])


def test_equal_values_hash_equal() -> None:
    assert row_hash({"p": Decimal("20")}, ["p"]) == row_hash({"p": Decimal("20.00")}, ["p"])
    india = timezone(timedelta(hours=5, minutes=30))
    same_instant = NOW.astimezone(india)
    assert same_instant != NOW.replace(tzinfo=None)
    assert row_hash({"t": same_instant}, ["t"]) == row_hash({"t": NOW}, ["t"])
    assert row_hash({"p": Decimal("20.01")}, ["p"]) != row_hash({"p": Decimal("20.00")}, ["p"])


def test_row_hash_needs_every_listed_column() -> None:
    with pytest.raises(KeyError):
        row_hash({"a": 1}, ["a", "b"])
    assert json.loads(json.dumps(row_hash({}, []))) == row_hash({}, [])


def test_surrogate_key() -> None:
    digest = hashlib.sha256(b"customers|42|2000").digest()
    assert surrogate_key("customers", 42, 2000) == int.from_bytes(digest[:8], "big") >> 1
    keys = {
        surrogate_key("customers", 42, 2000),
        surrogate_key("customers", 42, 2001),
        surrogate_key("customers", 43, 2000),
        surrogate_key("products", 42, 2000),
    }
    assert len(keys) == 4
    assert surrogate_key("customers", 42, 2000) == surrogate_key("customers", 42, 2000)


def test_surrogate_keys_are_positive_and_fit_a_bigint() -> None:
    keys = [surrogate_key("orders", n, lsn) for n in range(200) for lsn in (1, 2**40, 2**62)]
    assert all(0 < key < 2**63 for key in keys)
    assert len(set(keys)) == len(keys)
