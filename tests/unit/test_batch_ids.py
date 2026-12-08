from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta, timezone

import pytest

from cdc_pipeline.batch_ids import BATCH_ID_PATTERN, new_batch_id, validate_batch_id

NOW = datetime(2026, 12, 9, 10, 15, 0, tzinfo=UTC)


def test_format() -> None:
    batch_id = new_batch_id(NOW)
    assert BATCH_ID_PATTERN.fullmatch(batch_id)
    assert batch_id.startswith("b_20261209T101500_")
    assert validate_batch_id(batch_id) == batch_id


def test_time_is_converted_to_utc() -> None:
    ist = timezone(timedelta(hours=5, minutes=30))
    assert new_batch_id(NOW.astimezone(ist)).startswith("b_20261209T101500_")


def test_naive_time_is_rejected() -> None:
    with pytest.raises(ValueError):
        new_batch_id(datetime(2026, 12, 9, 10, 15))


def test_deterministic_with_seeded_rng() -> None:
    assert new_batch_id(NOW, random.Random(7)) == new_batch_id(NOW, random.Random(7))


def test_ids_sort_by_start_time() -> None:
    times = [NOW + timedelta(seconds=s) for s in (0, 1, 60, 86_400, 40 * 86_400)]
    ids = [new_batch_id(t) for t in times]
    assert sorted(ids) == ids


@pytest.mark.parametrize(
    "value",
    [
        "b_x",
        "../etc",
        "",
        "b_20261209T101500_3FA9C2",
        "b_20261209T101500_3fa9c2\n",
        "b_20261209T101500_3fa9c2; DROP TABLE x",
        "b_２0261209T101500_3fa9c2",  # full-width digit
    ],
)
def test_validate_rejects(value: str) -> None:
    with pytest.raises(ValueError):
        validate_batch_id(value)
