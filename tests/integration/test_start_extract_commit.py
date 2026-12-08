from __future__ import annotations

from dataclasses import replace
from typing import Any

import pytest
from fakes import FakeEventSource

from cdc_pipeline.batch_ids import validate_batch_id
from cdc_pipeline.errors import (
    BatchNotFoundError,
    BatchStateError,
    ConfigError,
    EmptyBatchSignal,
    KafkaIOError,
    OffsetOutOfRangeError,
)
from cdc_pipeline.pipeline.steps import (
    PipelineContext,
    RecoveryReport,
    commit_offsets,
    extract,
    recover,
    start_batch,
)
from cdc_pipeline.types import BatchStatus, OffsetRange

S = BatchStatus
CUSTOMERS, PRODUCTS, ORDERS = (f"cdc.public.{n}" for n in ("customers", "products", "orders"))


def kafka(ctx: PipelineContext) -> FakeEventSource:
    assert isinstance(ctx.source, FakeEventSource)
    return ctx.source


def planned(ranges: tuple[OffsetRange, ...]) -> dict[tuple[str, int], tuple[int, int]]:
    return {(r.topic, r.partition): (r.start_offset, r.end_offset) for r in ranges}


def raw(ctx: PipelineContext, batch_id: str) -> list[dict[str, Any]]:
    return ctx.warehouse.query(
        "SELECT * FROM {raw_cdc_events} WHERE batch_id = @batch_id "
        "ORDER BY kafka_topic, kafka_partition, kafka_offset",
        {"batch_id": batch_id},
    )


def contents(rows: list[dict[str, Any]]) -> list[tuple[str, int, int, str | None]]:
    return [
        (r["kafka_topic"], r["kafka_partition"], r["kafka_offset"], r["message_value"])
        for r in rows
    ]


def publish_by_hand(ctx: PipelineContext, batch_id: str) -> None:
    """Walk the states that Phases 7 to 9 will fill in."""
    for status in (S.STAGED, S.AUDITED, S.PUBLISHED):
        ctx.store.update(batch_id, now=ctx.now_fn(), status=status)


def seed_messages(ctx: PipelineContext) -> None:
    kafka(ctx).append(CUSTOMERS, 0, "c0", "c1", "c2")
    kafka(ctx).append(ORDERS, 1, "o0", None)


def test_start_plans_from_zero_when_nothing_is_committed(ctx: PipelineContext) -> None:
    seed_messages(ctx)
    batch = start_batch(ctx, "test")
    assert validate_batch_id(batch.batch_id) == batch.batch_id
    assert (batch.status, batch.triggered_by, batch.finished_at) == (S.STARTED, "test", None)
    assert batch.started_at == ctx.now_fn()
    assert (batch.gate_results, batch.events_total) == ((), None)
    assert set(batch.step_durations_ms) == {"start_batch"}
    assert len(batch.offset_ranges) == 6  # every partition of every topic
    assert planned(batch.offset_ranges)[(CUSTOMERS, 0)] == (0, 3)
    assert planned(batch.offset_ranges)[(ORDERS, 1)] == (0, 2)
    assert planned(batch.offset_ranges)[(PRODUCTS, 0)] == (0, 0)
    assert kafka(ctx).committed == {}


def test_start_plans_from_the_committed_offset_and_caps(ctx: PipelineContext) -> None:
    seed_messages(ctx)
    ctx.settings = replace(ctx.settings, max_events_per_partition=1)
    kafka(ctx).committed[(CUSTOMERS, 0)] = 1
    ranges = planned(start_batch(ctx, "test").offset_ranges)
    assert ranges[(CUSTOMERS, 0)] == (1, 2)
    assert ranges[(ORDERS, 1)] == (0, 1)


def test_nothing_to_read_gives_an_empty_batch(ctx: PipelineContext) -> None:
    batch = start_batch(ctx, "test")
    assert (batch.status, batch.finished_at) == (S.EMPTY, ctx.now_fn())
    with pytest.raises(EmptyBatchSignal):
        extract(ctx, batch.batch_id)
    with pytest.raises(EmptyBatchSignal):
        commit_offsets(ctx, batch.batch_id)
    assert ctx.store.get(batch.batch_id) == batch


def test_extract_writes_exactly_the_planned_messages(ctx: PipelineContext) -> None:
    seed_messages(ctx)
    batch = start_batch(ctx, "test")
    kafka(ctx).append(CUSTOMERS, 0, "late")  # arrives after planning
    done = extract(ctx, batch.batch_id)
    assert (done.status, done.events_total) == (S.EXTRACTED, 5)
    assert set(done.step_durations_ms) == {"start_batch", "extract"}
    expected = [
        (CUSTOMERS, 0, 0, "c0"),
        (CUSTOMERS, 0, 1, "c1"),
        (CUSTOMERS, 0, 2, "c2"),
        (ORDERS, 1, 0, "o0"),
        (ORDERS, 1, 1, None),  # a tombstone is landed as it came
    ]
    assert contents(raw(ctx, batch.batch_id)) == expected
    assert extract(ctx, batch.batch_id).events_total == 5  # again: same rows, not doubled
    assert contents(raw(ctx, batch.batch_id)) == expected
    assert kafka(ctx).committed == {}


def test_a_failed_read_leaves_the_batch_started(ctx: PipelineContext) -> None:
    seed_messages(ctx)
    batch = start_batch(ctx, "test")
    kafka(ctx).fail_on.add("read")
    with pytest.raises(KafkaIOError):
        extract(ctx, batch.batch_id)
    after = ctx.store.get(batch.batch_id)
    assert (after.status, set(after.step_durations_ms)) == (S.STARTED, {"start_batch"})
    kafka(ctx).fail_on.clear()
    assert extract(ctx, batch.batch_id).status is S.EXTRACTED


def test_recover(ctx: PipelineContext) -> None:
    seed_messages(ctx)
    published = start_batch(ctx, "test").batch_id
    extract(ctx, published)
    publish_by_hand(ctx, published)
    others: dict[BatchStatus, str] = {}
    # Insert the leftovers directly: start_batch would recover them as it went.
    template = ctx.store.get(published)
    for number, status in enumerate((S.STARTED, S.EXTRACTED, S.STAGED, S.AUDITED, S.BLOCKED)):
        others[status] = f"b_20261209T11000{number}_bbbbbb"
        ctx.store.create(replace(template, batch_id=others[status], status=status))

    report = recover(ctx)

    in_flight = [others[s] for s in (S.STARTED, S.EXTRACTED, S.STAGED, S.AUDITED)]
    assert report == RecoveryReport((published,), tuple(in_flight))
    done = ctx.store.get(published)
    assert (done.status, done.committed_at) == (S.COMMITTED, ctx.now_fn())
    assert kafka(ctx).committed[(CUSTOMERS, 0)] == 3
    assert {ctx.store.get(b).status for b in in_flight} == {S.ABANDONED}
    assert ctx.store.get(others[S.BLOCKED]).status is S.BLOCKED
    assert recover(ctx) == RecoveryReport((), ())


def test_the_next_start_rereads_an_abandoned_batch(ctx: PipelineContext) -> None:
    seed_messages(ctx)
    first = start_batch(ctx, "test")
    extract(ctx, first.batch_id)  # then the run "crashes"
    second = start_batch(ctx, "test")
    assert ctx.store.get(first.batch_id).status is S.ABANDONED
    assert second.offset_ranges == first.offset_ranges
    with pytest.raises(BatchStateError):
        extract(ctx, first.batch_id)


def test_start_fails_if_recovery_cannot_commit(ctx: PipelineContext) -> None:
    seed_messages(ctx)
    batch_id = start_batch(ctx, "test").batch_id
    extract(ctx, batch_id)
    publish_by_hand(ctx, batch_id)
    kafka(ctx).fail_on.add("commit")
    with pytest.raises(KafkaIOError):
        start_batch(ctx, "test")
    assert ctx.store.get(batch_id).status is S.PUBLISHED
    assert len(ctx.store.recent(10)) == 1


def test_commit_offsets(ctx: PipelineContext) -> None:
    seed_messages(ctx)
    batch = start_batch(ctx, "test")
    extract(ctx, batch.batch_id)
    with pytest.raises(BatchStateError):
        commit_offsets(ctx, batch.batch_id)  # not published yet
    assert kafka(ctx).committed == {}
    publish_by_hand(ctx, batch.batch_id)

    done = commit_offsets(ctx, batch.batch_id)
    assert (done.status, done.committed_at, done.finished_at) == (
        S.COMMITTED,
        ctx.now_fn(),
        ctx.now_fn(),
    )
    assert kafka(ctx).committed == {
        (r.topic, r.partition): r.end_offset for r in batch.offset_ranges
    }
    kafka(ctx).fail_on.add("commit")  # a second call must not touch Kafka
    assert commit_offsets(ctx, batch.batch_id) == done
    kafka(ctx).fail_on.clear()
    assert start_batch(ctx, "test").status is S.EMPTY


def test_lost_events_stop_the_batch(ctx: PipelineContext) -> None:
    seed_messages(ctx)
    kafka(ctx).committed[(CUSTOMERS, 0)] = 1
    kafka(ctx).low_watermarks[(CUSTOMERS, 0)] = 2
    with pytest.raises(OffsetOutOfRangeError):
        start_batch(ctx, "test")
    assert ctx.store.recent(10) == []


def test_steps_need_a_batch_and_a_source(ctx: PipelineContext) -> None:
    with pytest.raises(BatchNotFoundError):
        extract(ctx, "b_20261209T101500_ffffff")
    ctx.source = None
    with pytest.raises(ConfigError):
        start_batch(ctx, "test")
