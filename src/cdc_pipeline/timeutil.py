"""UTC time helpers. Every datetime in the project is timezone-aware UTC unless stated."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

# valid_from of a first SCD2 version that came from a snapshot.
EPOCH_START: datetime = datetime(1970, 1, 1, tzinfo=UTC)
# valid_to of open SCD2 versions.
OPEN_END: datetime = datetime(9999, 12, 31, tzinfo=UTC)


def _require_aware(dt: datetime) -> None:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"expected a timezone-aware datetime, got naive {dt!r}")


def utc_now() -> datetime:
    return datetime.now(UTC)


def from_epoch_ms(ms: int) -> datetime:
    return EPOCH_START + timedelta(milliseconds=ms)


def parse_iso_utc(value: str) -> datetime:
    """Parse an ISO-8601 string that carries an offset or Z; return it in UTC."""
    parsed = datetime.fromisoformat(value)
    _require_aware(parsed)
    return parsed.astimezone(UTC)


def to_naive_utc(dt: datetime) -> datetime:
    """For DuckDB writes."""
    _require_aware(dt)
    return dt.astimezone(UTC).replace(tzinfo=None)


def from_naive_utc(dt: datetime) -> datetime:
    """For DuckDB reads."""
    if dt.tzinfo is not None:
        raise ValueError(f"expected a naive datetime, got {dt!r}")
    return dt.replace(tzinfo=UTC)


def isoformat_z(dt: datetime) -> str:
    """Format as 2026-12-09T10:00:00.000000Z."""
    _require_aware(dt)
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
