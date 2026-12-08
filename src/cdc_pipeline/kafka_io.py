"""Reading bounded offset ranges from Kafka (DESIGN §11).

A batch plans its offsets first and commits them only after publish, so the consumer uses
`assign()` (no group rebalances) and never commits on its own.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from datetime import datetime
from typing import Any, Protocol

from confluent_kafka import (
    TIMESTAMP_NOT_AVAILABLE,
    Consumer,
    KafkaException,
    TopicPartition,
)

from cdc_pipeline.config import Settings
from cdc_pipeline.errors import ExtractTimeoutError, KafkaIOError, OffsetOutOfRangeError
from cdc_pipeline.logging_setup import get_logger
from cdc_pipeline.timeutil import from_epoch_ms, utc_now
from cdc_pipeline.types import OffsetRange, PartitionLag, RawEvent

_log = get_logger(__name__)
_REQUEST_TIMEOUT_S = 10.0
_Partition = tuple[str, int]  # (topic, partition)


class EventSource(Protocol):
    def plan_offsets(
        self, topics: Sequence[str], max_events_per_partition: int
    ) -> list[OffsetRange]: ...

    def read_range(
        self, ranges: Sequence[OffsetRange], batch_id: str, timeout_s: float
    ) -> list[RawEvent]: ...

    def commit(self, ranges: Sequence[OffsetRange]) -> None: ...

    def lag(self, topics: Sequence[str]) -> list[PartitionLag]: ...

    def close(self) -> None: ...


@contextmanager
def _kafka_errors(action: str) -> Iterator[None]:
    try:
        yield
    except KafkaException as exc:
        raise KafkaIOError(f"Kafka {action} failed: {exc}") from exc


def _checked(answers: list[Any], action: str) -> list[Any]:
    """Kafka reports some failures per partition instead of raising."""
    for answer in answers:
        if answer.error is not None:
            where = f"{answer.topic}[{answer.partition}]"
            raise KafkaIOError(f"Kafka {action} failed for {where}: {answer.error}")
    return answers


def _text(data: bytes | None) -> str | None:
    # Debezium writes UTF-8. A stray message that is not must not block the pipeline: it is
    # landed with replacement characters, and validation deals with it.
    return None if data is None else data.decode("utf-8", errors="replace")


class KafkaEventSource:
    """`EventSource` on a confluent_kafka consumer."""

    def __init__(
        self,
        bootstrap_servers: str,
        group_id: str,
        now_fn: Callable[[], datetime] = utc_now,
    ) -> None:
        self._now_fn = now_fn
        self._consumer = Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": group_id,
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "isolation.level": "read_committed",
                "auto.offset.reset": "earliest",
                "logger": _log,  # keeps the client's own messages in our JSON format
            }
        )

    def plan_offsets(
        self, topics: Sequence[str], max_events_per_partition: int
    ) -> list[OffsetRange]:
        ranges = []
        with _kafka_errors("offset planning"):
            for (topic, partition), committed, low, high in self._positions(topics):
                if committed is not None and not low <= committed <= high:
                    raise OffsetOutOfRangeError(
                        f"{topic}[{partition}]: committed offset {committed} is outside "
                        f"the retained range {low}..{high}; events were lost"
                    )
                start = low if committed is None else committed
                end = min(high, start + max_events_per_partition)
                ranges.append(OffsetRange(topic, partition, start, end))
        return ranges

    def read_range(
        self, ranges: Sequence[OffsetRange], batch_id: str, timeout_s: float
    ) -> list[RawEvent]:
        wanted = [r for r in ranges if r.count > 0]
        if not wanted:
            return []
        with _kafka_errors("read"):
            # `auto.offset.reset` would silently skip over events that retention removed.
            for r in wanted:
                low, _ = self._watermarks(r.topic, r.partition)
                if r.start_offset < low:
                    raise OffsetOutOfRangeError(
                        f"{r.topic}[{r.partition}]: offset {r.start_offset} is no longer "
                        f"retained (oldest is {low})"
                    )
            self._consumer.assign(
                [TopicPartition(r.topic, r.partition, r.start_offset) for r in wanted]
            )
            try:
                events = self._consume(wanted, batch_id, timeout_s)
            finally:
                self._consumer.unassign()
        return sorted(events, key=lambda e: (e.kafka_topic, e.kafka_partition, e.kafka_offset))

    def commit(self, ranges: Sequence[OffsetRange]) -> None:
        if not ranges:
            return
        with _kafka_errors("commit"):
            current = self._committed([(r.topic, r.partition) for r in ranges])
            offsets = []
            for r in ranges:
                committed = current[(r.topic, r.partition)]
                if committed is None or committed < r.end_offset:
                    offsets.append(TopicPartition(r.topic, r.partition, r.end_offset))
                elif r.count > 0:  # an idle partition being already committed is normal
                    _log.warning(
                        "offset already committed",
                        extra={
                            "topic": r.topic,
                            "partition": r.partition,
                            "committed": committed,
                            "end_offset": r.end_offset,
                        },
                    )
            if offsets:
                _checked(self._consumer.commit(offsets=offsets, asynchronous=False), "commit")

    def lag(self, topics: Sequence[str]) -> list[PartitionLag]:
        with _kafka_errors("lag lookup"):
            return [
                PartitionLag(
                    topic,
                    partition,
                    committed,
                    high,
                    high - (low if committed is None else committed),
                )
                for (topic, partition), committed, low, high in self._positions(topics)
            ]

    def close(self) -> None:
        self._consumer.close()

    def _watermarks(self, topic: str, partition: int) -> tuple[int, int]:
        marks = self._consumer.get_watermark_offsets(
            TopicPartition(topic, partition), timeout=_REQUEST_TIMEOUT_S
        )
        if marks is None:
            raise KafkaIOError(f"timed out reading the watermarks of {topic}[{partition}]")
        low, high = marks
        return low, high

    def _committed(self, partitions: Sequence[_Partition]) -> dict[_Partition, int | None]:
        answers = self._consumer.committed(
            [TopicPartition(topic, partition) for topic, partition in partitions],
            timeout=_REQUEST_TIMEOUT_S,
        )
        return {
            (a.topic, a.partition): a.offset if a.offset >= 0 else None
            for a in _checked(answers, "offset lookup")
        }

    def _positions(self, topics: Sequence[str]) -> list[tuple[_Partition, int | None, int, int]]:
        """(partition, committed offset, low watermark, high watermark) for every partition."""
        # List every topic: asking for one by name could auto-create it.
        known = self._consumer.list_topics(timeout=_REQUEST_TIMEOUT_S).topics
        missing = [t for t in topics if t not in known or not known[t].partitions]
        if missing:
            raise KafkaIOError(
                f"topic(s) not found: {', '.join(missing)}; "
                "is the source seeded and the connector registered?"
            )
        partitions = sorted((t, p) for t in topics for p in known[t].partitions)
        committed = self._committed(partitions)
        return [(key, committed[key], *self._watermarks(*key)) for key in partitions]

    def _consume(
        self, ranges: Sequence[OffsetRange], batch_id: str, timeout_s: float
    ) -> list[RawEvent]:
        """Poll until every assigned partition has reached its end offset."""
        pending = {(r.topic, r.partition): r.end_offset for r in ranges}
        extracted_at = self._now_fn()
        deadline = time.monotonic() + timeout_s
        events: list[RawEvent] = []
        while pending:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                unread = ", ".join(f"{t}[{p}] up to {end}" for (t, p), end in pending.items())
                raise ExtractTimeoutError(f"not read within {timeout_s:g}s: {unread}")
            message = self._consumer.poll(min(1.0, remaining))
            if message is None:
                self._drop_finished(pending)
                continue
            if message.error() is not None:
                raise KafkaIOError(f"Kafka read failed: {message.error()}")
            key = (message.topic(), message.partition())
            end = pending.get(key)
            if end is None or message.offset() >= end:  # beyond this batch
                pending.pop(key, None)
                continue
            kind, millis = message.timestamp()
            events.append(
                RawEvent(
                    batch_id=batch_id,
                    kafka_topic=message.topic(),
                    kafka_partition=message.partition(),
                    kafka_offset=message.offset(),
                    kafka_timestamp=None
                    if kind == TIMESTAMP_NOT_AVAILABLE
                    else from_epoch_ms(millis),
                    message_key=_text(message.key()),
                    message_value=_text(message.value()),
                    extracted_at=extracted_at,
                )
            )
            if message.offset() == end - 1:
                del pending[key]
        return events

    def _drop_finished(self, pending: dict[_Partition, int]) -> None:
        """Offsets can have gaps, so also trust the consumer's own position."""
        asked = [TopicPartition(topic, partition) for topic, partition in pending]
        for answer in self._consumer.position(asked):
            key = (answer.topic, answer.partition)
            if answer.offset >= pending[key]:
                del pending[key]


def make_event_source(settings: Settings) -> KafkaEventSource:
    return KafkaEventSource(settings.kafka_bootstrap_servers, settings.kafka_consumer_group)
