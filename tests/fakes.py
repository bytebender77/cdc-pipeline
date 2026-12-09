"""In-memory stand-ins for outside services. Import as `from fakes import ...`."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

from cdc_pipeline.connector import ConnectClient
from cdc_pipeline.errors import ExtractTimeoutError, KafkaIOError, OffsetOutOfRangeError
from cdc_pipeline.types import OffsetRange, PartitionLag, RawEvent

Message = tuple[str | None, str | None]  # key, value


class FakeEventSource:
    """An `EventSource` over lists; a message's list index is its offset.

    `fail_on` may hold "read" or "commit". `low_watermarks` pretends retention removed
    everything below that offset.
    """

    def __init__(self, partitions: dict[tuple[str, int], list[Message]]) -> None:
        self.partitions = partitions
        self.committed: dict[tuple[str, int], int] = {}
        self.low_watermarks: dict[tuple[str, int], int] = {}
        self.fail_on: set[str] = set()
        self.timestamp = datetime(2026, 12, 9, 10, 0, 0, tzinfo=UTC)

    def append(self, topic: str, partition: int, *values: str | None) -> None:
        self.partitions.setdefault((topic, partition), []).extend((None, value) for value in values)

    def plan_offsets(
        self, topics: Sequence[str], max_events_per_partition: int
    ) -> list[OffsetRange]:
        ranges = []
        for topic, partition in self._keys(topics):
            low = self.low_watermarks.get((topic, partition), 0)
            high = len(self.partitions[(topic, partition)])
            committed = self.committed.get((topic, partition))
            if committed is not None and not low <= committed <= high:
                raise OffsetOutOfRangeError(f"{topic}[{partition}]: {committed} is not retained")
            start = low if committed is None else committed
            end = min(high, start + max_events_per_partition)
            ranges.append(OffsetRange(topic, partition, start, end))
        return ranges

    def read_range(
        self, ranges: Sequence[OffsetRange], batch_id: str, timeout_s: float
    ) -> list[RawEvent]:
        if "read" in self.fail_on:
            raise KafkaIOError("read failed (injected)")
        events = []
        for r in sorted(ranges, key=lambda r: (r.topic, r.partition)):
            log = self.partitions[(r.topic, r.partition)]
            if r.end_offset > len(log):
                raise ExtractTimeoutError(f"{r.topic}[{r.partition}] ends at {len(log)}")
            for offset in range(r.start_offset, r.end_offset):
                key, value = log[offset]
                events.append(
                    RawEvent(
                        batch_id=batch_id,
                        kafka_topic=r.topic,
                        kafka_partition=r.partition,
                        kafka_offset=offset,
                        kafka_timestamp=self.timestamp,
                        message_key=key,
                        message_value=value,
                        extracted_at=self.timestamp,
                    )
                )
        return events

    def commit(self, ranges: Sequence[OffsetRange]) -> None:
        if "commit" in self.fail_on:
            raise KafkaIOError("commit failed (injected)")
        for r in ranges:
            key = (r.topic, r.partition)
            if self.committed.get(key, -1) < r.end_offset:
                self.committed[key] = r.end_offset

    def lag(self, topics: Sequence[str]) -> list[PartitionLag]:
        result = []
        for key in self._keys(topics):
            committed = self.committed.get(key)
            high = len(self.partitions[key])
            position = self.low_watermarks.get(key, 0) if committed is None else committed
            result.append(PartitionLag(*key, committed, high, high - position))
        return result

    def close(self) -> None:
        pass

    def _keys(self, topics: Sequence[str]) -> list[tuple[str, int]]:
        missing = set(topics) - {topic for topic, _ in self.partitions}
        if missing:
            raise KafkaIOError(f"topic(s) not found: {', '.join(sorted(missing))}")
        return sorted(key for key in self.partitions if key[0] in topics)


class TickingClock:
    """A `now_fn` that moves forward a little on every call, so batches have distinct times."""

    def __init__(
        self,
        start: datetime = datetime(2026, 12, 9, 10, 15, 0, tzinfo=UTC),
        step: timedelta = timedelta(seconds=1),
    ) -> None:
        self.now, self.step = start, step

    def __call__(self) -> datetime:
        current = self.now
        self.now += self.step
        return current


def lag(n: int, partition: int = 0) -> PartitionLag:
    return PartitionLag("cdc.public.orders", partition, 0, n, n)


def status(connector: str = "RUNNING", *tasks: str) -> dict[str, Any]:
    return {
        "name": "cdc-postgres",
        "connector": {"state": connector},
        "tasks": [{"id": i, "state": state} for i, state in enumerate(tasks or ("RUNNING",))],
    }


class FakeConnection:
    def __init__(self, row: tuple[Any, ...] | None) -> None:
        self.row, self.sql, self.params = row, "", ()

    def execute(self, sql: str, params: tuple[Any, ...]) -> FakeConnection:
        self.sql, self.params = sql, params
        return self

    def fetchone(self) -> tuple[Any, ...] | None:
        return self.row


class StubSource:
    def __init__(self, lags: list[PartitionLag] | Exception) -> None:
        self.lags = lags

    def close(self) -> None:
        pass

    def lag(self, topics: Any) -> list[PartitionLag]:
        if isinstance(self.lags, Exception):
            raise self.lags
        return self.lags


class StubConnect(ConnectClient):
    def __init__(self, reply: dict[str, Any] | Exception) -> None:
        super().__init__("http://unused")
        self.reply = reply

    def connector_status(self, name: str) -> dict[str, Any]:
        if isinstance(self.reply, Exception):
            raise self.reply
        return self.reply


class FakeSourceDb:
    """A source database holding rows as tuples in the order reconcile selects them."""

    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self.rows = rows
        self.queries: list[object] = []

    def execute(self, query: object) -> FakeSourceDb:
        self.queries.append(query)
        return self

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self.rows
