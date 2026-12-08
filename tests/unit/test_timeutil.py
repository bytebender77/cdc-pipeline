from __future__ import annotations

from datetime import UTC, datetime

import pytest

from cdc_pipeline.timeutil import (
    EPOCH_START,
    OPEN_END,
    from_epoch_ms,
    from_naive_utc,
    isoformat_z,
    parse_iso_utc,
    to_naive_utc,
    utc_now,
)

TEN = datetime(2026, 12, 9, 10, 0, 0, tzinfo=UTC)


def test_constants() -> None:
    assert datetime(1970, 1, 1, tzinfo=UTC) == EPOCH_START
    assert datetime(9999, 12, 31, tzinfo=UTC) == OPEN_END


def test_utc_now_is_aware() -> None:
    assert utc_now().tzinfo is UTC


def test_from_epoch_ms_is_exact() -> None:
    assert from_epoch_ms(1796810400000) == TEN
    assert from_epoch_ms(1796807702123).microsecond == 123000


@pytest.mark.parametrize(
    "value",
    ["2026-12-09T10:00:00Z", "2026-12-09T10:00:00.000000Z", "2026-12-09T15:30:00+05:30"],
)
def test_parse_iso_utc_converts_to_utc(value: str) -> None:
    parsed = parse_iso_utc(value)
    assert parsed == TEN
    assert parsed.tzinfo is UTC


@pytest.mark.parametrize("value", ["2026-12-09T10:00:00", "2026-12-09", "not a date"])
def test_parse_iso_utc_rejects_naive_or_garbage(value: str) -> None:
    with pytest.raises(ValueError):
        parse_iso_utc(value)


def test_naive_round_trip() -> None:
    naive = to_naive_utc(parse_iso_utc("2026-12-09T15:30:00+05:30"))
    assert naive == datetime(2026, 12, 9, 10, 0, 0)
    assert naive.tzinfo is None
    assert from_naive_utc(naive) == TEN


def test_conversions_reject_the_wrong_kind() -> None:
    with pytest.raises(ValueError):
        to_naive_utc(datetime(2026, 12, 9))
    with pytest.raises(ValueError):
        from_naive_utc(TEN)
    with pytest.raises(ValueError):
        isoformat_z(datetime(2026, 12, 9))


def test_isoformat_z() -> None:
    assert isoformat_z(TEN) == "2026-12-09T10:00:00.000000Z"
    assert isoformat_z(OPEN_END) == "9999-12-31T00:00:00.000000Z"
